use std::{
    fs::{self, File},
    io::{self, ErrorKind, Read, Seek, Write},
};

use shardis_engine::storage::{Part, Storage};
use tempfile::{tempdir, tempfile};

fn part(len: u64, selected: bool, data: &[u8]) -> io::Result<Part> {
    let mut file = tempfile()?;
    file.write_all(data)?;
    Ok(Part {
        len,
        selected,
        file,
    })
}

fn bytes(mut file: &File) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    file.rewind()?;
    file.read_to_end(&mut out)?;
    Ok(out)
}

#[test]
fn malformed_layouts_and_surplus_bytes_are_rejected_without_truncation() -> io::Result<()> {
    let largest = i64::MAX as u64;
    for (total, parts) in [
        (0, vec![part(0, true, b"")?]),
        (1, vec![]),
        (3, vec![part(2, true, b"")?]),
        (2, vec![part(3, true, b"")?]),
        (1, vec![part(0, true, b"x")?, part(1, true, b"")?]),
        (u64::MAX, vec![part(u64::MAX, false, b"")?]),
        (
            u64::MAX,
            vec![
                part(largest, true, b"")?,
                part(largest, false, b"")?,
                part(2, true, b"")?,
            ],
        ),
    ] {
        assert_eq!(
            Storage::new(total, parts).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    for selected in [true, false] {
        let large = part(3, selected, b"preserve me")?;
        let watch = large.file.try_clone()?;
        assert!(Storage::new(3, vec![large]).is_err());
        assert_eq!(bytes(&watch)?, b"preserve me");
    }
    Ok(())
}

#[test]
fn all_ranges_span_empty_selected_and_skipped_files_in_torrent_order() -> io::Result<()> {
    let sizes = [
        (0, true),
        (2, false),
        (0, false),
        (3, true),
        (0, true),
        (1, false),
        (2, true),
        (0, true),
    ];
    let parts: Vec<_> = sizes
        .iter()
        .map(|&(n, s)| part(n, s, b""))
        .collect::<io::Result<_>>()?;
    let watch = parts
        .iter()
        .map(|p| p.file.try_clone())
        .collect::<io::Result<Vec<_>>>()?;
    let mut store = Storage::new(8, parts)?;
    store.write(0, b"abcdefgh")?;
    store.finish()?;
    let expected: [&[u8]; 8] = [b"", b"ab", b"", b"cde", b"", b"f", b"gh", b""];
    for (file, expected) in watch.iter().zip(expected) {
        assert_eq!(bytes(file)?, expected);
    }
    let selected = [0, 0, 1, 1, 1, 0, 1, 1];
    for start in 0..=8 {
        for end in start..=8 {
            let mut out = vec![0; end - start];
            store.read(start as u64, &mut out)?;
            assert_eq!(out, &b"abcdefgh"[start..end]);
            assert_eq!(
                store.selected(start as u64, (end - start) as u32),
                selected[start..end].iter().sum::<u32>()
            );
        }
    }
    Ok(())
}

#[test]
fn shared_piece_uses_only_scratch_for_the_skipped_file() -> io::Result<()> {
    for (selected, skipped) in [(33545, 16000), (16385, 16383), (65535, 1)] {
        let dir = tempdir()?;
        let user_file = dir.path().join("skip.bin");
        fs::write(&user_file, b"private existing file")?;
        let contents: Vec<_> = (0..selected + skipped).map(|i| (i % 251) as u8).collect();
        let data = part(selected, true, b"")?;
        let scratch = part(skipped, false, b"")?;
        let (first, last) = (data.file.try_clone()?, scratch.file.try_clone()?);
        let mut store = Storage::new(selected + skipped, vec![data, scratch])?;
        for (i, block) in contents.chunks(16384).enumerate().rev() {
            store.write((i * 16384) as u64, block)?;
        }
        let mut copy = vec![0; contents.len()];
        store.read(0, &mut copy)?;
        store.finish()?;
        assert_eq!(store.selected(0, contents.len() as u32), selected as u32);
        assert_eq!(copy, contents);
        assert_eq!(bytes(&first)?, contents[..selected as usize]);
        assert_eq!(bytes(&last)?, contents[selected as usize..]);
        assert_eq!(fs::read(&user_file)?, b"private existing file");
    }
    Ok(())
}

#[test]
fn bounds_are_checked_before_writes_even_near_the_u64_limit() -> io::Result<()> {
    let max = i64::MAX as u64;
    let tail = part(1, true, b"A")?;
    let watch = tail.file.try_clone()?;
    let mut s = Storage::new(
        u64::MAX,
        vec![part(max, false, b"")?, part(max, false, b"")?, tail],
    )?;
    assert_eq!(s.total(), u64::MAX);
    assert_eq!(s.selected(u64::MAX - u64::from(u32::MAX), u32::MAX), 1);
    assert_eq!(s.selected(u64::MAX - 1, 2), 0);
    s.read(u64::MAX, &mut [])?;
    s.write(u64::MAX, &[])?;
    assert!(s.read(u64::MAX, &mut [0]).is_err());
    assert!(s.write(u64::MAX - 1, b"xy").is_err());
    assert_eq!(bytes(&watch)?, b"A");
    s.write(u64::MAX - 1, b"x")?;
    s.finish()?;
    assert_eq!(bytes(&watch)?, b"x");
    Ok(())
}

#[test]
fn unwritten_holes_do_not_count_as_written_zeroes() -> io::Result<()> {
    let mut s = Storage::new(10, vec![part(10, true, b"01")?])?;
    s.write(6, b"6789")?;
    s.write(3, b"34")?;
    assert_eq!(
        s.read(2, &mut [0]).unwrap_err().kind(),
        ErrorKind::UnexpectedEof
    );
    assert_eq!(s.finish().unwrap_err().kind(), ErrorKind::UnexpectedEof);
    s.write(2, b"23")?;
    s.write(5, b"56")?;
    s.write(4, b"45")?;
    let mut out = [0; 10];
    s.read(0, &mut out)?;
    assert_eq!(&out, b"0123456789");
    s.finish()
}

#[test]
fn unexpected_resize_and_disk_errors_reach_the_caller() -> io::Result<()> {
    let first = part(3, true, b"abc")?;
    let second = part(2, false, b"de")?;
    let (a, b) = (first.file.try_clone()?, second.file.try_clone()?);
    let mut s = Storage::new(5, vec![first, second])?;
    assert!(s.write(4, b"xy").is_err());
    assert!(s.write(6, b"").is_err());
    assert_eq!(bytes(&b)?, b"de");
    b.set_len(3)?;
    assert!(s.write(1, b"xyz").is_err());
    assert_eq!(bytes(&a)?, b"abc");
    assert_eq!(b.metadata()?.len(), 3);
    assert!(s.finish().is_err());
    b.set_len(1)?;
    assert_eq!(
        s.read(3, &mut [0; 2]).unwrap_err().kind(),
        ErrorKind::UnexpectedEof
    );

    let dir = tempdir()?;
    let p = dir.path().join("protected");
    fs::write(&p, b"abc")?;
    let mut readonly = Storage::new(
        3,
        vec![Part {
            len: 3,
            selected: true,
            file: File::open(&p)?,
        }],
    )?;
    assert!(readonly.write(0, b"xyz").is_err());
    assert_eq!(fs::read(&p)?, b"abc");
    let mut writeonly = Storage::new(
        3,
        vec![Part {
            len: 3,
            selected: true,
            file: File::options().write(true).open(&p)?,
        }],
    )?;
    assert!(writeonly.read(0, &mut [0; 3]).is_err());
    Ok(())
}

#[test]
fn reselect_moves_only_verified_ranges_to_new_authorized_files() -> io::Result<()> {
    let original = part(4, true, b"ABCD")?;
    let service = part(5, false, b"12345")?;
    let kept = part(1, true, b"Z")?;
    let old = original.file.try_clone()?;
    let unchanged = Part {
        len: 1,
        selected: true,
        file: kept.file.try_clone()?,
    };
    let mut s = Storage::new(10, vec![original, service, kept])?;
    let scratch = part(4, false, b"")?;
    let target = part(5, true, b"")?;
    let (new_scratch, new_file) = (scratch.file.try_clone()?, target.file.try_clone()?);
    s.reselect(vec![scratch, target, unchanged], &[2..7, 8..10])?;
    assert_eq!(s.selected(0, 10), 6);
    assert!(s.read(0, &mut [0; 2]).is_err());
    assert!(s.finish().is_err());
    let mut checked = [0; 5];
    s.read(2, &mut checked)?;
    assert_eq!(&checked, b"CD123");
    assert!(s.read(7, &mut [0]).is_err());
    s.write(7, b"4")?;
    s.finish()?;
    assert_eq!(bytes(&old)?, b"ABCD");
    assert_eq!(&bytes(&new_scratch)?[2..], b"CD");
    assert_eq!(bytes(&new_file)?, b"12345");
    let active = s.into_parts();
    assert!(!active[0].selected && active[1].selected && active[2].selected);
    assert_eq!(bytes(&active[1].file)?, b"12345");
    assert_eq!(bytes(&active[2].file)?, b"Z");
    Ok(())
}

#[test]
fn reselect_rejects_nonempty_targets_and_invalid_geometry_before_copying() -> io::Result<()> {
    let mut s = Storage::new(5, vec![part(2, true, b"ab")?, part(3, false, b"cde")?])?;
    let empty = part(2, false, b"")?;
    let existing = part(3, true, b"!")?;
    let (a, b) = (empty.file.try_clone()?, existing.file.try_clone()?);
    let verified = [0..2, 2..5];
    let error = s.reselect(vec![empty, existing], &verified).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::AlreadyExists);
    assert_eq!(bytes(&a)?, b"");
    assert_eq!(bytes(&b)?, b"!");
    assert!(s.reselect(vec![part(5, true, b"")?], &verified).is_err());
    assert!(
        s.reselect(vec![part(3, false, b"")?, part(2, true, b"")?], &verified)
            .is_err()
    );
    for ranges in [[0..2, 1..3], [0..2, 2..6], [0..2, 2..2], [3..4, 0..2]] {
        assert!(
            s.reselect(vec![part(2, false, b"")?, part(3, true, b"")?], &ranges)
                .is_err()
        );
    }
    assert_eq!(s.selected(0, 5), 2);
    let mut content = [0; 5];
    s.read(0, &mut content)?;
    assert_eq!(&content, b"abcde");
    Ok(())
}

#[test]
fn reselect_preflights_gaps_and_streams_large_verified_parts() -> io::Result<()> {
    let data: Vec<_> = (0..196_611).map(|i| (i % 251) as u8).collect();
    let length = data.len() as u64;
    let mut store = Storage::new(
        length + 4,
        vec![
            part(length, false, &data)?,
            part(0, true, b"")?,
            part(4, true, b"")?,
        ],
    )?;
    store.write(length + 1, b"xyz")?;
    let targets = || -> io::Result<Vec<Part>> {
        Ok(vec![
            part(length, true, b"")?,
            part(0, false, b"")?,
            part(4, false, b"")?,
        ])
    };
    let first = targets()?;
    let untouched = first[0].file.try_clone()?;
    let stale = [0..length, length..length + 4];
    assert_eq!(
        store.reselect(first, &stale).unwrap_err().kind(),
        ErrorKind::UnexpectedEof
    );
    assert_eq!(untouched.metadata()?.len(), 0);
    let next = targets()?;
    let complete = next[0].file.try_clone()?;
    store.reselect(next, &[0..length, length + 1..length + 4])?;
    store.finish()?;
    assert_eq!(bytes(&complete)?, data);
    Ok(())
}
