//! Text files as they are stored: compressed with gzip (`.gz`), or in an encoding other than UTF-8.

use std::fs::File;
use std::io::{self, BufWriter, Read, Write};
use std::path::Path;

use encoding_rs::{DecoderResult, Encoding};
use flate2::read::MultiGzDecoder;
use flate2::{Compress, Compression, Crc, FlushCompress, Status};

pub fn is_gzip(path: &Path) -> bool {
    path.extension().is_some_and(|e| e.eq_ignore_ascii_case("gz"))
}

/// Changes the bytes of files on their way in or out.
pub trait Through: std::fmt::Debug + Send + Sync {
    fn read(&self, from: Box<dyn Read + Send>) -> io::Result<Box<dyn Read + Send>>;
    fn write(&self, to: OutputFile) -> io::Result<Box<dyn Unfinished>>;
}

/// Something being written that has to be told when that is all.
pub trait Unfinished: Write + Send {
    fn finish(self: Box<Self>) -> io::Result<()>;
}

/// The content of a file; a `.gz` file is unpacked while it is read, and goes `through` after that.
pub fn open_file(path: &Path, through: Option<&dyn Through>) -> io::Result<Box<dyn Read + Send>> {
    let content = open_content(path)?;
    match through {
        Some(t) => t.read(content),
        None => Ok(content),
    }
}

fn open_content(path: &Path) -> io::Result<Box<dyn Read + Send>> {
    let file = File::open(path)?;
    if !is_gzip(path) {
        return Ok(Box::new(file));
    }
    Ok(Box::new(Unpacked(MultiGzDecoder::new(io::BufReader::with_capacity(1 << 17, file)))))
}

struct Unpacked<R>(R);

impl<R: Read> Read for Unpacked<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.0.read(out).map_err(|e| match e.kind() {
            io::ErrorKind::UnexpectedEof => io::Error::other("BAD_GZIP: the .gz file is cut off"),
            io::ErrorKind::InvalidInput | io::ErrorKind::InvalidData => io::Error::other(format!("BAD_GZIP: {e}")),
            _ => e,
        })
    }
}

/// What to do with bytes that do not belong to the encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BadText {
    Refuse,
    /// Put U+FFFD in their place, for the caller to find.
    Mark,
}

/// Gives any encoding as UTF-8.
pub struct Utf8Reader<R> {
    from: R,
    decoder: encoding_rs::Decoder,
    bad: BadText,
    raw: Vec<u8>,
    start: usize,
    end: usize,
    last: bool,
    done: bool,
}

impl<R: Read> Utf8Reader<R> {
    /// A byte order mark is left out, and goes before `encoding` if it says something else.
    pub fn new(from: R, encoding: &'static Encoding, bad: BadText) -> Self {
        let decoder = encoding.new_decoder();
        Self { from, decoder, bad, raw: vec![0; 1 << 16], start: 0, end: 0, last: false, done: false }
    }
}

impl<R: Read> Read for Utf8Reader<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        // The decoder needs room for at least one character.
        if out.len() < 16 {
            return Err(io::Error::other("the buffer is too small"));
        }
        while !self.done {
            if self.start == self.end && !self.last {
                (self.start, self.end) = (0, self.from.read(&mut self.raw)?);
                self.last = self.end == 0;
            }
            // Room for the mark.
            let room = out.len() - 3;
            let (result, read, mut written) =
                self.decoder.decode_to_utf8_without_replacement(&self.raw[self.start..self.end], &mut out[..room], self.last);
            self.start += read;
            match result {
                DecoderResult::Malformed(..) if self.bad == BadText::Mark => {
                    out[written..written + 3].copy_from_slice("\u{fffd}".as_bytes());
                    written += 3;
                }
                DecoderResult::Malformed(..) => {
                    let name = self.decoder.encoding().name();
                    return Err(io::Error::other(format!("the text is not valid {name}; set 'encoding' to the right one")));
                }
                DecoderResult::InputEmpty if self.last => self.done = true,
                _ => {}
            }
            if written > 0 {
                return Ok(written);
            }
        }
        Ok(0)
    }
}

/// A file being written. Call [`OutputFile::finish`] at the end.
pub enum OutputFile {
    Plain(BufWriter<File>),
    Gzip(GzipWriter<File>),
    Through(Box<dyn Unfinished>),
}

impl OutputFile {
    /// What is written goes `through` first, and is compressed if the name ends in `.gz`.
    pub fn create(path: &Path, threads: usize, through: Option<&dyn Through>) -> io::Result<Self> {
        let file = File::create(path)?;
        let file = if is_gzip(path) {
            Self::Gzip(GzipWriter::new(file, threads)?)
        } else {
            Self::Plain(BufWriter::with_capacity(1 << 20, file))
        };
        match through {
            Some(t) => t.write(file).map(Self::Through),
            None => Ok(file),
        }
    }

    pub fn finish(self) -> io::Result<()> {
        match self {
            Self::Plain(mut f) => f.flush(),
            Self::Gzip(f) => f.finish().map(|_| ()),
            Self::Through(f) => f.finish(),
        }
    }
}

impl Write for OutputFile {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(f) => f.write(data),
            Self::Gzip(f) => f.write(data),
            Self::Through(f) => f.write(data),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(f) => f.flush(),
            Self::Gzip(_) => Ok(()),
            Self::Through(f) => f.flush(),
        }
    }
}

/// How much text is compressed on its own. The file would change with it, but not with the number
/// of threads.
const BLOCK: usize = 1 << 20;

/// One ordinary gzip stream, compressed by several threads. It holds neither the time nor the name
/// of the file, so the same text always gives the same bytes.
pub struct GzipWriter<W> {
    to: W,
    threads: usize,
    waiting: Vec<u8>,
    crc: Crc,
}

impl<W: Write> GzipWriter<W> {
    pub fn new(mut to: W, threads: usize) -> io::Result<Self> {
        to.write_all(&[0x1F, 0x8B, 8, 0, 0, 0, 0, 0, 0, 0xFF])?;
        Ok(Self { to, threads: threads.max(1), waiting: Vec::new(), crc: Crc::new() })
    }

    fn compress(&mut self, last: bool) -> io::Result<()> {
        let mut blocks: Vec<&[u8]> = self.waiting.chunks(BLOCK).collect();
        if blocks.is_empty() {
            blocks.push(&[]);
        }
        let end = blocks.len() - 1;
        let packed: Vec<io::Result<(Vec<u8>, Crc)>> = std::thread::scope(|s| {
            let running: Vec<_> =
                blocks.iter().enumerate().map(|(i, b)| s.spawn(move || pack(b, last && i == end))).collect();
            running.into_iter().map(|h| h.join().unwrap_or_else(|_| Err(io::Error::other("compressing failed")))).collect()
        });
        for p in packed {
            let (bytes, crc) = p?;
            self.to.write_all(&bytes)?;
            self.crc.combine(&crc);
        }
        self.waiting.clear();
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<W> {
        self.compress(true)?;
        self.to.write_all(&self.crc.sum().to_le_bytes())?;
        // The length modulo 2^32, as the format wants it.
        self.to.write_all(&self.crc.amount().to_le_bytes())?;
        self.to.flush()?;
        Ok(self.to)
    }
}

impl<W: Write> Write for GzipWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        // Not before more follows: the last block ends the stream, however many threads there are.
        let full = BLOCK * self.threads;
        if self.waiting.len() == full && !data.is_empty() {
            self.compress(false)?;
        }
        let n = data.len().min(full - self.waiting.len());
        self.waiting.extend_from_slice(&data[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A piece of a deflate stream that ends on a whole byte, so that pieces can follow each other.
fn pack(text: &[u8], last: bool) -> io::Result<(Vec<u8>, Crc)> {
    let mut crc = Crc::new();
    crc.update(text);
    let mut packer = Compress::new(Compression::default(), false);
    let mut out = Vec::with_capacity(text.len() / 3 + 1024);
    let flush = if last { FlushCompress::Finish } else { FlushCompress::Sync };
    loop {
        let from = packer.total_in() as usize;
        let status = packer.compress_vec(&text[from..], &mut out, flush)?;
        let all = packer.total_in() as usize == text.len();
        // Room left over means that nothing is held back.
        if status == Status::StreamEnd || (!last && all && out.len() < out.capacity()) {
            return Ok((out, crc));
        }
        out.reserve(out.capacity().max(1024));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(lines: usize) -> Vec<u8> {
        (0..lines).flat_map(|i| format!("{i},{},text {}\n", i * 7919 % 10007, i % 13).into_bytes()).collect()
    }

    #[test]
    fn gzip_gives_back_the_text_and_does_not_depend_on_the_threads() {
        for text in [Vec::new(), b"a".to_vec(), text(300_000), vec![b'x'; 2 * BLOCK], text(400_000)[..3 * BLOCK].to_vec()] {
            let packed: Vec<Vec<u8>> = [1, 3, 8]
                .into_iter()
                .map(|threads| {
                    let mut w = GzipWriter::new(Vec::new(), threads).unwrap();
                    text.chunks(70_001).for_each(|c| w.write_all(c).unwrap());
                    w.finish().unwrap()
                })
                .collect();
            assert!(packed.iter().all(|p| *p == packed[0]));
            let mut back = Vec::new();
            // The plain decoder reads one stream only.
            flate2::read::GzDecoder::new(&packed[0][..]).read_to_end(&mut back).unwrap();
            assert!(back == text, "{} bytes", text.len());
        }
    }

    #[test]
    fn a_damaged_gzip_file_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.csv.gz");
        let mut f = OutputFile::create(&path, 2, None).unwrap();
        f.write_all(&text(1000)).unwrap();
        f.finish().unwrap();
        let whole = std::fs::read(&path).unwrap();
        let read = |bytes: &[u8]| {
            std::fs::write(&path, bytes).unwrap();
            open_file(&path, None).unwrap().read_to_end(&mut Vec::new())
        };
        assert_eq!(read(&whole).unwrap(), text(1000).len());
        assert_eq!(read(&[&whole[..], &whole[..]].concat()).unwrap(), 2 * text(1000).len());
        let mut wrong = whole.clone();
        let at = wrong.len() - 6;
        wrong[at] ^= 1;
        for bad in [&whole[..whole.len() - 20], &wrong, b"id,amt\n1,2\n"] {
            assert!(read(bad).unwrap_err().to_string().contains("BAD_GZIP"));
        }
    }

    #[test]
    fn bad_bytes_are_marked_or_refused() {
        // 中,<half a character>,文
        let big5 = b"\xA4\xA4,\xA4,\xA4\xE5";
        let read = |bad| {
            let mut out = String::new();
            Utf8Reader::new(&big5[..], encoding_rs::BIG5, bad).read_to_string(&mut out).map(|_| out)
        };
        assert_eq!(read(BadText::Mark).unwrap(), "中,\u{fffd},文");
        assert!(read(BadText::Refuse).unwrap_err().to_string().contains("not valid Big5"));
    }
}
