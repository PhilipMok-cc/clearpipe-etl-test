pub mod avro;
mod blocking;
mod catalog;
pub mod cache;
pub mod copybook;
pub mod db;
pub mod db2;
pub mod excel;
pub mod fixed;
pub mod fixed_write;
mod host;
pub mod kafka;
pub mod mssql;
pub mod mysql;
pub mod oracle;
pub mod postgres;
pub mod registry;
pub mod remote;
pub mod script;
pub mod secrets;
pub mod soap;
mod script_file;
pub mod tree;
pub mod rules;
mod upper;

pub use cache::{CacheLookup, NvmeCache};
pub use copybook::{
    decode_comp3, encode_comp3, encode_ebcdic_cp037, parse_copybook,
    CopybookCondition, CopybookField, CopybookLayout,
};
pub use excel::{look_at_sheets, stream_excel, SheetCells, ExcelSpec, ExcelWriter};
pub use script_file::FileScript;
pub use fixed::{stream_fixed, FixedSpec, FixedType, TextEncoding};
pub use fixed_write::{FixedWriteSpec, FixedWriter};

pub use tree::{stream_tree, TreeSpec};

/// Two TLS libraries are linked in; without a choice made here, a driver would stop the program.
pub(crate) fn choose_tls() {
    static TLS: std::sync::Once = std::sync::Once::new();
    TLS.call_once(|| {
        #[allow(deprecated)] // See `postgres::tls_config`.
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Decimal128Array, StringArray};

    #[test]
    fn copybook_redefines_comp3_dbcs_and_header_trailer() {
        let cpy = r#"
          01 TXN-REC.
             05 TXN-ID        PIC X(6).
             05 TXN-ID-ALIAS  REDEFINES TXN-ID PIC X(6).
             05 AMOUNT        PIC S9(5)V9(2) COMP-3.
             05 NOTE          PIC X(6).
        "#;
        let layout = parse_copybook(cpy).unwrap().remove(0);
        assert_eq!(layout.record_len, 16); // 6 + 4 + 6
        assert_eq!(layout.fields[1].offset, 0); // REDEFINES shares offset 0
        assert_eq!(layout.fields[1].redefines.as_deref(), Some("txn_id"));

        // Verify COMP-3 positive & negative roundtrip.
        let pos = encode_comp3(12345, 7);
        assert_eq!(decode_comp3(&pos).unwrap(), 12345);
        let neg = encode_comp3(-9950, 7);
        assert_eq!(decode_comp3(&neg).unwrap(), -9950);

        // Build full fixed-length file with HDR, 2 valid rows, 1 bad COMP-3 row, TRL0003.
        let dir = tempfile::tempdir().unwrap();
        let dat_path = dir.path().join("txn.dat");

        let mut buf = Vec::new();
        buf.extend_from_slice(&encode_ebcdic_cp037("HDR20261223", 16));
        // Valid row 1
        buf.extend_from_slice(&encode_ebcdic_cp037("TXN001", 6));
        buf.extend_from_slice(&encode_comp3(50025, 7));
        buf.extend_from_slice(&[0x0E, 0x4C, 0x41, 0x0F, 0x40, 0x40]);
        // Valid row 2 (negative amount)
        buf.extend_from_slice(&encode_ebcdic_cp037("TXN002", 6));
        buf.extend_from_slice(&encode_comp3(-1250, 7));
        buf.extend_from_slice(&encode_ebcdic_cp037("REF", 6));
        // Corrupt row 3 (invalid COMP-3 nibble 0xFF)
        buf.extend_from_slice(&encode_ebcdic_cp037("TXN003", 6));
        buf.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF]);
        buf.extend_from_slice(&encode_ebcdic_cp037("BAD", 6));
        buf.extend_from_slice(&encode_ebcdic_cp037("TRL0003", 16));
        std::fs::write(&dat_path, &buf).unwrap();

        let columns = ["txn_id", "txn_id_alias", "amount", "note"].map(String::from);
        let types = ["string(6)", "string(6) at 1", "packed(7, 2)", "string(6)"].map(String::from);
        let layout = ir::fixed::parse_fixed_columns(&columns.into_iter().zip(types).collect::<Vec<_>>()).unwrap();
        let spec = FixedSpec {
            types: vec![FixedType { layout: Some(layout), ..FixedType::default() }],
            encoding: Some(TextEncoding::parse("cp037").unwrap()),
            has_header_trailer: true,
            threads: 1,
            ..FixedSpec::default()
        };
        let (mut valid, mut reject) = (Vec::new(), Vec::new());
        let (counts, _) = stream_fixed(&[dat_path], &spec, &mut |kind, b| {
            if kind.is_some() { valid.push(b) } else { reject.push(b) }
            Ok(())
        })
        .unwrap();
        let out = operators::CsvRejectOutput::from_batches(valid, reject, counts).unwrap();
        assert_eq!(out.raw_rows, 3);
        assert_eq!(out.valid_rows, 2);
        assert_eq!(out.reject_rows, 1);

        let ids = out
            .valid_batch
            .column_by_name("txn_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ids.value(0), "TXN001");
        assert_eq!(ids.value(1), "TXN002");

        let amts = out
            .valid_batch
            .column_by_name("amount")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(amts.value(0), 50025);
        assert_eq!(amts.value(1), -1250);

        let notes = out
            .valid_batch
            .column_by_name("note")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(notes.value(0), "一");
    }

    #[test]
    fn copybook_tables_conditions_and_repeated_names() {
        let cpy = "01 R.\n 05 N PIC 9(9).\n 05 T OCCURS 2 TIMES.\n  10 A PIC X(2).\n   88 OK VALUES ARE 'A' 'B' THRU 'D', SPACES.\n  10 B REDEFINES A PIC 99.\n  10 C PIC S9(3) COMP OCCURS 2.\n 05 G1.\n  10 X PIC X.\n 05 G2 COMP-3.\n  10 X PIC S9(5).\n";
        let l = parse_copybook(cpy).unwrap().remove(0);
        let at: Vec<_> = l.fields.iter().map(|f| (f.name.as_str(), f.offset, f.byte_len)).collect();
        assert_eq!(
            at,
            [
                ("n", 0, 9), ("a_1", 9, 2), ("b_1", 9, 2), ("c_1_1", 11, 2), ("c_1_2", 13, 2),
                ("a_2", 15, 2), ("b_2", 15, 2), ("c_2_1", 17, 2), ("c_2_2", 19, 2), ("x", 21, 1), ("g2_x", 22, 3),
            ]
        );
        assert_eq!(l.record_len, 25);
        let values = &l.fields[1].conditions[0].values;
        assert_eq!(values[..], [("A".into(), None), ("B".into(), Some("D".into())), (String::new(), None)]);
        let two = parse_copybook("01 H.\n 05 T PIC X VALUE 'H'.\n01 D.\n 05 T PIC X VALUE 'D'.\n 05 V PIC 9.\n").unwrap();
        assert_eq!(two.iter().map(|l| (l.name.as_str(), l.record_len)).collect::<Vec<_>>(), [("h", 1), ("d", 2)]);
        let e = parse_copybook("01 R.\n 05 I OCCURS 1 TO 9 DEPENDING ON N PIC X.\n").unwrap_err().to_string();
        assert!(e.contains("there is no whole number 'n' before it"), "{e}");
    }

    #[test]
    fn nvme_cache_miss_then_hit_and_invalidation() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("dim.parquet");
        std::fs::write(&src, b"v1-bytes").unwrap();
        let cache = NvmeCache::new(dir.path().join("cache"));

        let first = cache.get_or_populate(&src).unwrap();
        assert!(!first.hit);
        let second = cache.get_or_populate(&src).unwrap();
        assert!(second.hit);
        assert_eq!(first.path, second.path);

        // Changing file size forces cache miss.
        std::fs::write(&src, b"v2-longer-bytes").unwrap();
        let third = cache.get_or_populate(&src).unwrap();
        assert!(!third.hit);
        let (count, _) = cache.stats().unwrap();
        assert_eq!(count, 2);
    }
}
