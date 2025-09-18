use std::io::Cursor;

use bytes::{BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use tokio_util::codec::Encoder;
use vector_config::configurable_component;
use vector_core::{config::DataType, event::Event, schema};

use crate::encoding::BuildError;

/// Config used to build a `AvroSerializer`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AvroSerializerConfig {
    /// Options for the Avro serializer.
    pub avro: AvroSerializerOptions,
}

impl AvroSerializerConfig {
    /// Creates a new `AvroSerializerConfig`.
    pub const fn new(schema: String) -> Self {
        Self {
            avro: AvroSerializerOptions {
                schema,
                use_ocf_format: false,
            },
        }
    }

    /// Creates a new `AvroSerializerConfig` with OCF format.
    pub const fn new_with_ocf(schema: String, use_ocf_format: bool) -> Self {
        Self {
            avro: AvroSerializerOptions {
                schema,
                use_ocf_format,
            },
        }
    }

    /// Build the `AvroSerializer` from this configuration.
    pub fn build(&self) -> Result<AvroSerializer, BuildError> {
        let schema = apache_avro::Schema::parse_str(&self.avro.schema)
            .map_err(|error| format!("Failed building Avro serializer: {error}"))?;
        Ok(AvroSerializer {
            schema,
            use_ocf_format: self.avro.use_ocf_format,
        })
    }

    /// The data type of events that are accepted by `AvroSerializer`.
    pub fn input_type(&self) -> DataType {
        DataType::Log
    }

    /// The schema required by the serializer.
    pub fn schema_requirement(&self) -> schema::Requirement {
        // TODO: Convert the Avro schema to a vector schema requirement.
        schema::Requirement::empty()
    }
}

/// Apache Avro serializer options.
#[configurable_component]
#[derive(Clone, Debug)]
pub struct AvroSerializerOptions {
    /// The Avro schema.
    #[configurable(metadata(
        docs::examples = r#"{ "type": "record", "name": "log", "fields": [{ "name": "message", "type": "string" }] }"#
    ))]
    #[configurable(metadata(docs::human_name = "Schema JSON"))]
    pub schema: String,

    /// Whether to use Avro Object Container File (OCF) format.
    ///
    /// When set to `true`, the serializer will produce Avro Object Container Files
    /// that include the schema within the file. This format is required for
    /// compatibility with systems like Google BigQuery that expect self-contained
    /// Avro files with embedded schemas.
    ///
    /// When set to `false` (default), the serializer produces raw Avro binary data
    /// without the schema, which is more compact but requires the schema to be
    /// provided separately by the consuming system.
    #[serde(default)]
    #[configurable(metadata(docs::advanced))]
    pub use_ocf_format: bool,
}

/// Serializer that converts an `Event` to bytes using the Apache Avro format.
#[derive(Debug, Clone)]
pub struct AvroSerializer {
    schema: apache_avro::Schema,
    use_ocf_format: bool,
}

impl AvroSerializer {
    /// Creates a new `AvroSerializer`.
    pub const fn new(schema: apache_avro::Schema) -> Self {
        Self {
            schema,
            use_ocf_format: false,
        }
    }

    /// Creates a new `AvroSerializer` with OCF format option.
    pub const fn with_ocf_format(schema: apache_avro::Schema, use_ocf_format: bool) -> Self {
        Self {
            schema,
            use_ocf_format,
        }
    }
}

impl Encoder<Event> for AvroSerializer {
    type Error = vector_common::Error;

    fn encode(&mut self, event: Event, buffer: &mut BytesMut) -> Result<(), Self::Error> {
        let log = event.into_log();
        let value = apache_avro::to_value(log)?;
        let value = value.resolve(&self.schema)?;

        if self.use_ocf_format {
            // Create a Writer to produce Avro Object Container File (OCF) format
            // This includes the schema in the file, making it compatible with BigQuery
            let mut cursor = Cursor::new(Vec::new());
            {
                let mut writer = apache_avro::Writer::new(&self.schema, &mut cursor);
                writer.append(value)?;
                writer.flush()?;
            }

            let bytes = cursor.into_inner();
            buffer.put_slice(&bytes);
        } else {
            // Use the original raw Avro datum format (for backward compatibility)
            let bytes = apache_avro::to_avro_datum(&self.schema, value)?;
            buffer.put_slice(&bytes);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;
    use indoc::indoc;
    use vector_core::event::{LogEvent, Value};
    use vrl::btreemap;

    use super::*;

    #[test]
    fn serialize_avro_raw_format() {
        let event = Event::Log(LogEvent::from(btreemap! {
            "foo" => Value::from("bar")
        }));
        let schema = indoc! {r#"
            {
                "type": "record",
                "name": "Log",
                "fields": [
                    {
                        "name": "foo",
                        "type": ["string"]
                    }
                ]
            }
        "#}
        .to_owned();
        let config = AvroSerializerConfig::new(schema);
        let mut serializer = config.build().unwrap();
        let mut bytes = BytesMut::new();

        serializer.encode(event, &mut bytes).unwrap();

        // Should produce raw Avro datum (backward compatibility)
        assert_eq!(bytes.freeze(), b"\0\x06bar".as_slice());
    }

    #[test]
    fn serialize_avro_ocf() {
        let event = Event::Log(LogEvent::from(btreemap! {
            "foo" => Value::from("bar")
        }));
        let schema = indoc! {r#"
            {
                "type": "record",
                "name": "Log",
                "fields": [
                    {
                        "name": "foo",
                        "type": ["string"]
                    }
                ]
            }
        "#}
        .to_owned();
        let config = AvroSerializerConfig::new_with_ocf(schema.clone(), true);
        let mut serializer = config.build().unwrap();
        let mut bytes = BytesMut::new();

        serializer.encode(event.clone(), &mut bytes).unwrap();

        // Verify that the output is a valid Avro OCF file by trying to read it back
        let schema_parsed = apache_avro::Schema::parse_str(&schema).unwrap();
        let frozen_bytes = bytes.freeze();
        let reader = apache_avro::Reader::new(&frozen_bytes[..]).unwrap();

        // Check that the schema in the file matches our expected schema
        assert_eq!(reader.writer_schema(), &schema_parsed);

        // Read back the record and verify the content
        let records: Result<Vec<_>, _> = reader.collect();
        let records = records.unwrap();
        assert_eq!(records.len(), 1);

        if let apache_avro::types::Value::Record(fields) = &records[0] {
            assert_eq!(fields.len(), 1);
            if let Some((name, apache_avro::types::Value::Union(_, value))) = fields.first() {
                assert_eq!(name, "foo");
                if let apache_avro::types::Value::String(s) = value.as_ref() {
                    assert_eq!(s, "bar");
                }
            }
        }

        // Verify the output starts with OCF magic bytes
        assert_eq!(&frozen_bytes[0..3], b"Obj");
    }
}
