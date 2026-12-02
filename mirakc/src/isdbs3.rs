use std::ffi::OsString;
use std::io;
use std::path::PathBuf;

use clap::Parser;

#[derive(Parser)]
#[command(name = "mirakc isdb-s3")]
struct Arguments {
    #[arg(long)]
    frontend: PathBuf,
    #[arg(long)]
    demux: PathBuf,
    #[arg(long)]
    dvr: PathBuf,
    #[arg(long)]
    frequency: u32,
    #[arg(long)]
    stream_id: u32,
}

pub fn main(args: &[OsString]) -> io::Result<()> {
    let args = Arguments::parse_from(
        std::iter::once(OsString::from("isdb-s3")).chain(args.iter().cloned()),
    );
    run(args)
}

#[cfg(not(target_os = "linux"))]
fn run(_: Arguments) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "Linux DVB is required",
    ))
}

#[cfg(target_os = "linux")]
fn run(args: Arguments) -> io::Result<()> {
    use std::fs::OpenOptions;
    use std::os::fd::AsRawFd;

    #[repr(C)]
    #[derive(Copy, Clone)]
    struct Buffer {
        data: [u8; 32],
        len: u32,
        reserved: [u32; 3],
        ptr: *mut std::ffi::c_void,
    }
    #[repr(C)]
    #[derive(Copy, Clone)]
    union Value {
        data: u32,
        buffer: Buffer,
    }
    #[repr(C, packed)]
    struct Property {
        cmd: u32,
        reserved: [u32; 3],
        value: Value,
        result: i32,
    }
    #[repr(C)]
    struct Properties {
        num: u32,
        props: *mut Property,
    }
    #[repr(C)]
    struct PesFilter {
        pid: u16,
        input: u32,
        output: u32,
        pes_type: u32,
        flags: u32,
    }

    unsafe extern "C" {
        fn ioctl(fd: i32, request: std::ffi::c_ulong, ...) -> i32;
    }
    const fn iow<T>(nr: u32) -> std::ffi::c_ulong {
        ((1u32 << 30) | ((std::mem::size_of::<T>() as u32) << 16) | (b'o' as u32) << 8 | nr) as _
    }
    fn property(cmd: u32, data: u32) -> Property {
        Property {
            cmd,
            reserved: [0; 3],
            value: Value { data },
            result: 0,
        }
    }

    let frontend = OpenOptions::new()
        .read(true)
        .write(true)
        .open(args.frontend)?;
    let demux = OpenOptions::new().read(true).write(true).open(args.demux)?;
    let mut properties = [
        property(2, 0),
        property(17, 9),
        property(3, args.frequency),
        property(42, args.stream_id),
        property(1, 0),
    ];
    let props = Properties {
        num: properties.len() as u32,
        props: properties.as_mut_ptr(),
    };
    if unsafe { ioctl(frontend.as_raw_fd(), iow::<Properties>(82), &props) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let filter = PesFilter {
        pid: 0x2000,
        input: 0,
        output: 2,
        pes_type: 20,
        flags: 4,
    };
    if unsafe { ioctl(demux.as_raw_fd(), iow::<PesFilter>(44), &filter) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut dvr = OpenOptions::new().read(true).open(args.dvr)?;
    io::copy(&mut dvr, &mut io::stdout().lock())?;
    Ok(())
}
