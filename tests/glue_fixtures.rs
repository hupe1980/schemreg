//! AWS Java framing fixtures. Compressed streams can differ across encoders.
use schemreg::{
    GlueCompression, GlueSchemaVersionId, decode_glue_wire_format, encode_glue_wire_format,
};
use std::fmt::Write;

fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

#[test]
fn aws_frames_round_trip() {
    let fixtures = include_str!("fixtures/glue.tsv");
    assert_eq!(fixtures.lines().count(), 6);
    let mut output = String::new();
    for row in fixtures.lines() {
        let fields: Vec<_> = row.split('\t').collect();
        let id: GlueSchemaVersionId = fields[1].parse().unwrap();
        let body = bytes(fields[2]);
        let frame = bytes(fields[3]);
        let mode = match fields[0] {
            "NONE" => GlueCompression::None,
            "ZLIB" if cfg!(feature = "glue") => GlueCompression::Zlib,
            "ZLIB" => {
                assert!(decode_glue_wire_format(&frame).is_err());
                continue;
            }
            _ => panic!("unknown fixture mode"),
        };
        let (actual, payload) = decode_glue_wire_format(&frame).unwrap();
        assert!(actual == id && payload == body);
        let encoded = encode_glue_wire_format(actual, &payload, mode).unwrap();
        assert!(encoded[..18] == frame[..18]);
        if mode == GlueCompression::None {
            assert!(encoded == frame);
        }
        for b in encoded {
            write!(output, "{b:02x}").unwrap();
        }
        output.push('\n');
    }
    if let Some(path) = std::env::var_os("SCHEMREG_GLUE_OUTPUT") {
        std::fs::write(path, output).unwrap();
    }
}
