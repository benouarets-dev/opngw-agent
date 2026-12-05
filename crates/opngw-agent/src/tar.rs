//! A minimal tar writer (ustar, regular files and directories) for files the runner copies into
//! a container through the Docker API (`PUT /containers/{id}/archive`), and a reader for the
//! archives it copies out (`GET /containers/{id}/archive`).

use std::io::{Read, Write};
use std::path::Path;

const BLOCK: usize = 512;

/// Longest name a GNU long-name entry carries (Docker's Go reader has no smaller limit).
const MAX_NAME: usize = 4096;

fn header(name: &str, size: u64, directory: bool) -> [u8; BLOCK] {
    header_of(name, size, if directory { b'5' } else { b'0' })
}

fn header_of(name: &str, size: u64, kind: u8) -> [u8; BLOCK] {
    let directory = kind == b'5';
    // A longer name is in the GNU long-name entry before this header (see `Writer::name`).
    let short = &name.as_bytes()[..name.len().min(100)];
    let mut h = [0u8; BLOCK];
    h[..short.len()].copy_from_slice(short);
    let octal = |h: &mut [u8; BLOCK], at: usize, width: usize, value: u64| {
        let text = format!("{value:0width$o}\0", width = width - 1);
        h[at..at + width].copy_from_slice(text.as_bytes());
    };
    octal(&mut h, 100, 8, if directory { 0o755 } else { 0o644 });
    octal(&mut h, 108, 8, 0);
    octal(&mut h, 116, 8, 0);
    if size < 0o77_777_777_777 {
        octal(&mut h, 124, 12, size);
    } else {
        // Larger than 8 GiB: base-256 (a GNU extension Docker's Go reader understands).
        h[124] = 0x80;
        h[128..136].copy_from_slice(&size.to_be_bytes());
    }
    octal(&mut h, 136, 12, 0);
    h[156] = kind;
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");
    // The checksum is computed with its own field as spaces.
    h[148..156].copy_from_slice(b"        ");
    let sum: u32 = h.iter().map(|b| u32::from(*b)).sum();
    let text = format!("{sum:06o}\0 ");
    h[148..156].copy_from_slice(text.as_bytes());
    h
}

/// Writes a tar archive: directories (names ending in `/`), then files from disk or memory.
pub struct Writer<W: Write> {
    out: W,
}

impl<W: Write> Writer<W> {
    pub const fn new(out: W) -> Self {
        Self { out }
    }

    /// A GNU long-name entry (`././@LongLink`, type `L`) for a name longer than 100 bytes; the
    /// reader below and Docker's understand it.
    fn name(&mut self, name: &str) -> Result<(), String> {
        if name.len() <= 100 {
            return Ok(());
        }
        if name.len() > MAX_NAME {
            return Err(format!("tar entry name too long: {name}"));
        }
        let mut data = name.as_bytes().to_vec();
        data.push(0);
        let h = header_of("././@LongLink", data.len() as u64, b'L');
        self.out.write_all(&h).map_err(|e| e.to_string())?;
        self.out.write_all(&data).map_err(|e| e.to_string())?;
        self.pad(data.len() as u64)
    }

    pub fn directory(&mut self, name: &str) -> Result<(), String> {
        self.name(name)?;
        let h = header(name, 0, true);
        self.out.write_all(&h).map_err(|e| e.to_string())
    }

    pub fn bytes(&mut self, name: &str, data: &[u8]) -> Result<(), String> {
        self.name(name)?;
        let h = header(name, data.len() as u64, false);
        self.out.write_all(&h).map_err(|e| e.to_string())?;
        self.out.write_all(data).map_err(|e| e.to_string())?;
        self.pad(data.len() as u64)
    }

    pub fn file(&mut self, name: &str, path: &Path) -> Result<(), String> {
        let mut file = std::fs::File::open(path).map_err(|e| e.to_string())?;
        let size = file.metadata().map_err(|e| e.to_string())?.len();
        self.name(name)?;
        let h = header(name, size, false);
        self.out.write_all(&h).map_err(|e| e.to_string())?;
        let copied =
            std::io::copy(&mut (&mut file).take(size), &mut self.out).map_err(|e| e.to_string())?;
        if copied != size {
            return Err(format!("{} changed while archiving", path.display()));
        }
        self.pad(size)
    }

    fn pad(&mut self, size: u64) -> Result<(), String> {
        let partial = usize::try_from(size % BLOCK as u64).unwrap_or(0);
        let rest = (BLOCK - partial) % BLOCK;
        self.out
            .write_all(&vec![0u8; rest])
            .map_err(|e| e.to_string())
    }

    /// Ends the archive (two empty blocks).
    pub fn finish(mut self) -> Result<W, String> {
        self.out
            .write_all(&[0u8; 2 * BLOCK])
            .map_err(|e| e.to_string())?;
        Ok(self.out)
    }
}

/// Reads an octal (or base-256) number field.
fn number(field: &[u8]) -> Result<u64, String> {
    if field.first().is_some_and(|b| b & 0x80 != 0) {
        let mut value = 0u64;
        for b in &field[1..] {
            value = value
                .checked_mul(256)
                .and_then(|v| v.checked_add(u64::from(*b)))
                .ok_or("tar number too large")?;
        }
        return Ok(value);
    }
    let text: String = field
        .iter()
        .take_while(|b| **b != 0)
        .map(|b| char::from(*b))
        .collect();
    let text = text.trim();
    if text.is_empty() {
        return Ok(0);
    }
    u64::from_str_radix(text, 8).map_err(|_| format!("invalid tar number {text:?}"))
}

fn text(field: &[u8]) -> String {
    String::from_utf8_lossy(field.split(|b| *b == 0).next().unwrap_or_default()).into_owned()
}

/// The `path` record of a PAX extended header.
fn pax_path(data: &[u8]) -> Option<String> {
    let mut rest = data;
    while !rest.is_empty() {
        let space = rest.iter().position(|b| *b == b' ')?;
        let length: usize = std::str::from_utf8(&rest[..space]).ok()?.parse().ok()?;
        let record = rest.get(space + 1..length)?;
        if let Some(path) = record.strip_prefix(b"path=") {
            return Some(
                String::from_utf8_lossy(path.strip_suffix(b"\n").unwrap_or(path)).into_owned(),
            );
        }
        rest = rest.get(length..)?;
    }
    None
}

/// Regular files of an archive, by path with the first component (the archived directory's own
/// name) removed. Directories are implied; links and devices are refused, as are paths that
/// leave the archive and more than `max_files` files or `max_bytes` bytes.
pub fn files(
    archive: &[u8],
    max_files: usize,
    max_bytes: u64,
) -> Result<Vec<(String, Vec<u8>)>, String> {
    let mut out = Vec::new();
    let mut total = 0u64;
    let mut at = 0usize;
    let mut long_name: Option<String> = None;
    while at + BLOCK <= archive.len() {
        let h = &archive[at..at + BLOCK];
        if h.iter().all(|b| *b == 0) {
            break;
        }
        let size = number(&h[124..136])?;
        let kind = h[156];
        let start = at + BLOCK;
        let length = usize::try_from(size).map_err(|_| "tar entry too large")?;
        let end = start
            .checked_add(length)
            .filter(|end| *end <= archive.len())
            .ok_or("truncated tar archive")?;
        let data = &archive[start..end];
        at = start + length.div_ceil(BLOCK) * BLOCK;
        let mut name = text(&h[0..100]);
        if &h[257..262] == b"ustar" {
            let prefix = text(&h[345..500]);
            if !prefix.is_empty() {
                name = format!("{prefix}/{name}");
            }
        }
        if let Some(long) = long_name.take() {
            name = long;
        }
        match kind {
            b'x' => {
                long_name = pax_path(data);
                continue;
            }
            b'L' => {
                long_name = Some(text(data));
                continue;
            }
            b'g' | b'5' => continue,
            b'0' | 0 => {}
            _ => return Err(format!("tar entry {name:?} is not a regular file")),
        }
        let relative = name
            .trim_start_matches("./")
            .split_once('/')
            .map_or_else(String::new, |(_, rest)| {
                rest.trim_end_matches('/').to_owned()
            });
        if relative.is_empty()
            || relative.starts_with('/')
            || relative
                .split('/')
                .any(|p| p.is_empty() || p == "." || p == "..")
        {
            return Err(format!("tar entry {name:?} has an unusable path"));
        }
        total += size;
        if out.len() >= max_files || total > max_bytes {
            return Err(format!(
                "more than {max_files} files or {} MiB",
                max_bytes >> 20
            ));
        }
        out.push((relative, data.to_vec()));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archives_are_read_back_without_their_top_directory() {
        let mut writer = Writer::new(Vec::new());
        writer.directory("worker/").unwrap();
        writer
            .bytes("worker/index.js", b"export default {}")
            .unwrap();
        writer.directory("worker/lib/").unwrap();
        writer
            .bytes("worker/lib/a.wasm", &[0, 97, 115, 109])
            .unwrap();
        let archive = writer.finish().unwrap();
        let found = files(&archive, 10, 1 << 20).unwrap();
        assert_eq!(
            found,
            vec![
                ("index.js".to_owned(), b"export default {}".to_vec()),
                ("lib/a.wasm".to_owned(), vec![0, 97, 115, 109]),
            ]
        );
        assert!(files(&archive, 1, 1 << 20).is_err());
        assert!(files(&archive, 10, 4).is_err());
        let mut writer = Writer::new(Vec::new());
        writer.bytes("worker/../escape.js", b"x").unwrap();
        assert!(files(&writer.finish().unwrap(), 10, 1 << 20).is_err());
    }

    #[test]
    fn long_names_get_a_gnu_long_name_entry() {
        let long = format!(
            "opngw-workerd/a/{}/assets/index-0123456789.js",
            "w".repeat(90)
        );
        let mut writer = Writer::new(Vec::new());
        writer
            .directory(&format!("{}/", &long[..long.len() - 22]))
            .unwrap();
        writer.bytes(&long, b"js").unwrap();
        writer.bytes("opngw-workerd/short.js", b"s").unwrap();
        let archive = writer.finish().unwrap();
        let found = files(&archive, 10, 1 << 20).unwrap();
        assert_eq!(
            found,
            vec![
                (long["opngw-workerd/".len()..].to_owned(), b"js".to_vec()),
                ("short.js".to_owned(), b"s".to_vec()),
            ]
        );
        let mut writer = Writer::new(Vec::new());
        assert!(writer.bytes(&"x".repeat(MAX_NAME + 1), b"").is_err());
    }

    #[test]
    fn pax_paths_name_the_next_entry() {
        let record = "path=worker/a/very/long/name.js\n";
        let line = format!("{} {record}", record.len() + 3);
        assert_eq!(
            pax_path(line.as_bytes()).as_deref(),
            Some("worker/a/very/long/name.js")
        );
    }

    #[test]
    fn large_sizes_use_base_256() {
        let h = header("big", 9 << 30, false);
        assert_eq!(h[124], 0x80);
        assert_eq!(h[125..128], [0, 0, 0]);
        assert_eq!(
            u64::from_be_bytes(h[128..136].try_into().unwrap_or_default()),
            9 << 30
        );
    }

    #[test]
    fn archives_are_read_by_tar() {
        let dir = std::env::temp_dir().join(format!("opngw-tar-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("{e}"));
        let source = dir.join("big.bin");
        std::fs::write(&source, vec![7u8; 1000]).unwrap_or_else(|e| panic!("{e}"));
        let mut writer = Writer::new(Vec::new());
        writer.directory("r/").unwrap_or_else(|e| panic!("{e}"));
        writer
            .bytes("r/a.txt", b"hello")
            .unwrap_or_else(|e| panic!("{e}"));
        writer
            .file("r/big.bin", &source)
            .unwrap_or_else(|e| panic!("{e}"));
        let archive = writer.finish().unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(archive.len() % BLOCK, 0);
        let path = dir.join("t.tar");
        std::fs::write(&path, &archive).unwrap_or_else(|e| panic!("{e}"));
        let out = dir.join("out");
        std::fs::create_dir_all(&out).unwrap_or_else(|e| panic!("{e}"));
        let status = std::process::Command::new("tar")
            .arg("-xf")
            .arg(&path)
            .arg("-C")
            .arg(&out)
            .status()
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(status.success());
        assert_eq!(
            std::fs::read(out.join("r/a.txt")).unwrap_or_default(),
            b"hello"
        );
        assert_eq!(
            std::fs::read(out.join("r/big.bin"))
                .unwrap_or_default()
                .len(),
            1000
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}
