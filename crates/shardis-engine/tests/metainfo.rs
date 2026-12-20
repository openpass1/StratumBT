use std::io::{self, ErrorKind};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::metainfo::Info;

const BLOCK: u32 = 16 * 1024;

fn hash(raw: &[u8]) -> [u8; 20] {
    digest(&SHA1_FOR_LEGACY_USE_ONLY, raw)
        .as_ref()
        .try_into()
        .unwrap()
}

fn info(fields: &str, size: u32, hashes: usize) -> Vec<u8> {
    let n = 20 * hashes;
    let mut raw = format!("d{fields}12:piece lengthi{size}e6:pieces{n}:").into_bytes();
    raw.resize(raw.len() + n, 0xab);
    raw.push(b'e');
    raw
}

fn parse(raw: &[u8]) -> io::Result<Info> {
    Info::parse(hash(raw), raw)
}

fn reject(raw: &[u8]) {
    assert_eq!(parse(raw).unwrap_err().kind(), ErrorKind::InvalidData);
}

fn file(path: &[&str], len: i64, extra: &str) -> String {
    let mut entry = format!("d6:lengthi{len}e{extra}4:pathl");
    for part in path {
        entry.push_str(&format!("{}:{part}", part.len()));
    }
    entry.push_str("ee");
    entry
}

fn multi(files: &[String]) -> Vec<u8> {
    info(
        &format!("4:name4:demo5:filesl{}e", files.concat()),
        BLOCK,
        1,
    )
}

#[test]
fn verifies_exact_unsorted_info_before_publishing_a_wire_layout() {
    let raw = info("4:name6:фай6:lengthi16385e7:privatei0e", BLOCK, 2);
    let parsed = parse(&raw).unwrap();
    assert_eq!(parsed.name(), "фай");
    assert_eq!(parsed.length(), 16385);
    assert_eq!(parsed.files().len(), 1);
    assert_eq!(parsed.files()[0].path, ["фай"]);
    assert!(!parsed.files()[0].padding);
    parsed.torrent().unwrap();
    let reordered = info("6:lengthi16385e4:name6:фай7:privatei0e", BLOCK, 2);
    assert!(parse(&reordered).is_ok());
    assert!(Info::parse(hash(&raw), &reordered).is_err());
    reject(&[raw.as_slice(), b"e"].concat());
    reject(&[b"d4:info", raw.as_slice(), b"e"].concat());
}

#[test]
fn preserves_file_order_empty_files_and_repeated_padding_ranges() {
    let pad = file(&[".pad", "4"], 4, "4:attr1:p");
    let raw = multi(&[
        file(&["z", "data"], 8, ""),
        pad.clone(),
        file(&["empty"], 0, ""),
        pad,
        file(&["a"], 3, ""),
    ]);
    let parsed = parse(&raw).unwrap();
    let files = parsed.files();
    assert_eq!(parsed.length(), 19);
    assert_eq!(files.len(), 5);
    assert_eq!(files[0].path, ["z", "data"]);
    assert_eq!(files[1].path, [".pad", "4"]);
    assert!(files[1].padding && files[3].padding);
    assert_eq!(files[2].len, 0);
    assert_eq!(files[4].path, ["a"]);
    reject(&multi(&[file(&[".pad", "1"], 1, "4:attr1:p")]));
    reject(&multi(&[
        file(&[".pad", "1"], 1, "4:attr1:p"),
        file(&[".PAD", "1"], 1, ""),
    ]));
}

#[test]
fn rejects_private_hybrid_link_and_ambiguous_layouts() {
    for field in [
        "7:privatei1e",
        "7:private1:0",
        "12:meta versioni2e",
        "9:file treede",
        "12:piece layersde",
        "4:attr2:hl",
        "12:symlink pathle",
        "4:attri0e",
        "5:filesle",
        "6:lengthi1e",
        "10:name.utf-83:alt",
    ] {
        reject(&info(&format!("4:name1:x6:lengthi1e{field}"), BLOCK, 1));
    }
    for field in [
        "4:attr1:l",
        "12:symlink pathl1:xe",
        "18:symlink path.utf-8le",
        "11:pieces root0:",
        "10:path.utf-8l1:ye",
    ] {
        reject(&multi(&[file(&["x"], 1, field)]));
    }
    reject(&multi(&[]));
    reject(&multi(&[file(&[], 1, "")]));
    reject(&multi(&[file(&["a"], -1, ""), file(&["b"], 10, "")]));
    reject(&multi(&[
        file(&["a"], i64::MAX, ""),
        file(&["b"], i64::MAX, ""),
        file(&["c"], 3, ""),
    ]));
}

#[test]
fn rejects_invalid_utf8_windows_devices_streams_and_file_directory_aliases() {
    for bad in [
        "",
        ".",
        "..",
        "aux.dat",
        "NUL .txt",
        "COM1",
        "lpt².prn",
        "conin$",
        "child/name",
        r"child\name",
        "C:",
        "file:stream",
        "x ",
        "x.",
        "a\0b",
        "*.txt",
        &"📁".repeat(128),
    ] {
        reject(&multi(&[file(&[bad], 1, "")]));
        reject(&info(
            &format!("4:name{}:{bad}6:lengthi1e", bad.len()),
            BLOCK,
            1,
        ));
    }
    let mut raw = info("4:name1:x6:lengthi1e", BLOCK, 1);
    raw[9] = 0xff;
    reject(&raw);
    for other in [&["ПАПКА"][..], &["папка", "child"][..]] {
        let a = file(&["Папка"], 1, "");
        let b = file(other, 1, "");
        reject(&multi(&[a.clone(), b.clone()]));
        reject(&multi(&[b, a]));
    }
}

#[test]
fn geometry_and_metadata_have_independent_limits() {
    for (size, count, length) in [
        (0, 1, 1),
        (BLOCK - 1, 1, 1),
        (4_194_305, 1, 1),
        (BLOCK, 0, 0),
        (BLOCK, 2, 1),
        (BLOCK, 1, 16_385),
        (BLOCK, 65_537, 65_537 * u64::from(BLOCK)),
    ] {
        reject(&info(&format!("4:name1:x6:lengthi{length}e"), size, count));
    }
    let max = info("4:name1:x6:lengthi274877906944e", 4_194_304, 65_536);
    assert_eq!(parse(&max).unwrap().length(), 274_877_906_944);
    reject(b"d4:name1:x6:lengthi1e12:piece lengthi16384e6:pieces1:xe");
    let oversized = format!("4:name1:x6:lengthi1e1:k2097152:{}", "x".repeat(2_097_152));
    reject(&info(&oversized, BLOCK, 1));
}
