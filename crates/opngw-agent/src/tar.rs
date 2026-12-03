//! A minimal tar writer (ustar, regular files and directories) for files the runner copies into
//! a container through the Docker API (`PUT /containers/{id}/archive`).

use std::io::{Read, Write};
use std::path::Path;

const BLOCK: usize = 512;

fn header(name: &str, size: u64, directory: bool) -> Result<[u8; BLOCK], String> {
    if name.len() > 100 {
        return Err(format!("tar entry name too long: {name}"));
    }
    let mut h = [0u8; BLOCK];
    h[..name.len()].copy_from_slice(name.as_bytes());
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
    h[156] = if directory { b'5' } else { b'0' };
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");
    // The checksum is computed with its own field as spaces.
    h[148..156].copy_from_slice(b"        ");
    let sum: u32 = h.iter().map(|b| u32::from(*b)).sum();
    let text = format!("{sum:06o}\0 ");
    h[148..156].copy_from_slice(text.as_bytes());
    Ok(h)
}

/// Writes a tar archive: directories (names ending in `/`), then files from disk or memory.
pub struct Writer<W: Write> {
    out: W,
}

impl<W: Write> Writer<W> {
    pub const fn new(out: W) -> Self {
        Self { out }
    }

    pub fn directory(&mut self, name: &str) -> Result<(), String> {
        let h = header(name, 0, true)?;
        self.out.write_all(&h).map_err(|e| e.to_string())
    }

    pub fn bytes(&mut self, name: &str, data: &[u8]) -> Result<(), String> {
        let h = header(name, data.len() as u64, false)?;
        self.out.write_all(&h).map_err(|e| e.to_string())?;
        self.out.write_all(data).map_err(|e| e.to_string())?;
        self.pad(data.len() as u64)
    }

    pub fn file(&mut self, name: &str, path: &Path) -> Result<(), String> {
        let mut file = std::fs::File::open(path).map_err(|e| e.to_string())?;
        let size = file.metadata().map_err(|e| e.to_string())?.len();
        let h = header(name, size, false)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_sizes_use_base_256() {
        let h = header("big", 9 << 30, false).unwrap_or_else(|e| panic!("{e}"));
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
