//! The few functions of IBM's client library (Db2 CLI) that are needed, behind safe types.

use std::cell::Cell;
use std::ffi::c_void;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::ptr::null_mut;
use std::sync::OnceLock;

use anyhow::{anyhow, bail, Context, Result};
use libloading::Library;

// Types in the database.
pub const CHAR: i16 = 1;
pub const NUMERIC: i16 = 2;
pub const DECIMAL: i16 = 3;
pub const INTEGER: i16 = 4;
pub const SMALLINT: i16 = 5;
pub const FLOAT: i16 = 6;
pub const REAL: i16 = 7;
pub const DOUBLE: i16 = 8;
pub const VARCHAR: i16 = 12;
pub const BOOLEAN: i16 = 16;
pub const TYPE_DATE: i16 = 91;
pub const TYPE_TIME: i16 = 92;
pub const TYPE_TIMESTAMP: i16 = 93;
pub const LONGVARCHAR: i16 = -1;
pub const BINARY: i16 = -2;
pub const VARBINARY: i16 = -3;
pub const LONGVARBINARY: i16 = -4;
pub const BIGINT: i16 = -5;
pub const BIT: i16 = -7;
pub const WCHAR: i16 = -8;
pub const WVARCHAR: i16 = -9;
pub const WLONGVARCHAR: i16 = -10;
pub const GRAPHIC: i16 = -95;
pub const VARGRAPHIC: i16 = -96;
pub const LONGVARGRAPHIC: i16 = -97;
pub const BLOB: i16 = -98;
pub const CLOB: i16 = -99;
pub const DBCLOB: i16 = -350;
pub const DECFLOAT: i16 = -360;
pub const XML: i16 = -370;

// Types in memory.
pub const C_BIGINT: i16 = -25;
pub const C_DOUBLE: i16 = 8;
pub const C_BIT: i16 = -7;
pub const C_DATE: i16 = 91;
pub const C_TIMESTAMP: i16 = 93;
pub const C_WCHAR: i16 = -8;

const ENV: i16 = 1;
const DBC: i16 = 2;
const STMT: i16 = 3;

const SUCCESS: i16 = 0;
const SUCCESS_WITH_INFO: i16 = 1;
const NO_DATA: i16 = 100;

const ATTR_ODBC_VERSION: i32 = 200;
const ATTR_AUTOCOMMIT: i32 = 102;
const ATTR_PARAMSET_SIZE: i32 = 22;
const ATTR_ROWS_FETCHED: i32 = 26;
const ATTR_ROW_ARRAY_SIZE: i32 = 27;
const IS_INTEGER: i32 = -6;

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct Date {
    pub year: i16,
    pub month: u16,
    pub day: u16,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct Time {
    pub year: i16,
    pub month: u16,
    pub day: u16,
    pub hour: u16,
    pub minute: u16,
    pub second: u16,
    pub nanos: u32,
}

type Handle = *mut c_void;
/// `SQLLEN` and `SQLULEN` have 32 bits in this library, on 64-bit systems too; the variant with 64
/// bits is a separate one, `libdb2o`.
pub type Len = i32;
pub type Size = u32;

macro_rules! functions {
    ($($field:ident = $name:literal ($($arg:ty),*);)*) => {
        struct Cli { $($field: unsafe extern "C" fn($($arg),*) -> i16,)* _library: Library }

        impl Cli {
            fn load(library: Library) -> Result<Self, libloading::Error> {
                // SAFETY: the signatures are those of IBM's sqlcli.h and sqlcli1.h for 64-bit systems.
                unsafe { Ok(Self { $($field: *library.get(concat!($name, "\0").as_bytes())?,)* _library: library }) }
            }
        }
    };
}

functions! {
    alloc_handle = "SQLAllocHandle" (i16, Handle, *mut Handle);
    free_handle = "SQLFreeHandle" (i16, Handle);
    set_env_attr = "SQLSetEnvAttr" (Handle, i32, *mut c_void, i32);
    set_connect_attr = "SQLSetConnectAttrW" (Handle, i32, *mut c_void, i32);
    set_stmt_attr = "SQLSetStmtAttrW" (Handle, i32, *mut c_void, i32);
    driver_connect = "SQLDriverConnectW" (Handle, *mut c_void, *mut u16, i16, *mut u16, i16, *mut i16, u16);
    disconnect = "SQLDisconnect" (Handle);
    get_diag_rec = "SQLGetDiagRecW" (i16, Handle, i16, *mut u16, *mut i32, *mut u16, i16, *mut i16);
    prepare = "SQLPrepareW" (Handle, *mut u16, i32);
    execute = "SQLExecute" (Handle);
    num_result_cols = "SQLNumResultCols" (Handle, *mut i16);
    describe_col = "SQLDescribeColW" (Handle, u16, *mut u16, i16, *mut i16, *mut i16, *mut Size, *mut i16, *mut i16);
    bind_col = "SQLBindCol" (Handle, u16, i16, *mut c_void, Len, *mut Len);
    bind_parameter = "SQLBindParameter" (Handle, u16, i16, i16, i16, Size, i16, *mut c_void, Len, *mut Len);
    fetch = "SQLFetch" (Handle);
    get_data = "SQLGetData" (Handle, u16, i16, *mut c_void, Len, *mut Len);
    row_count = "SQLRowCount" (Handle, *mut Len);
    end_tran = "SQLEndTran" (i16, Handle, i16);
}

/// Where the client may be: `IBM_DB_HOME`, a folder `clidriver` beside this program, the client of
/// a Db2 installation, or wherever the system looks for libraries.
fn places() -> Vec<PathBuf> {
    let file = if cfg!(windows) {
        "db2cli64.dll"
    } else if cfg!(target_os = "macos") {
        "libdb2.dylib"
    } else {
        "libdb2.so.1"
    };
    let mut homes = Vec::new();
    homes.extend(std::env::var_os("IBM_DB_HOME").map(PathBuf::from));
    homes.extend(std::env::current_exe().ok().and_then(|p| Some(p.parent()?.join("clidriver"))));
    homes.extend(std::env::var_os("HOME").map(|h| PathBuf::from(h).join("sqllib")));
    let mut out: Vec<PathBuf> = homes
        .iter()
        .flat_map(|h| ["lib", "lib64", "bin"].map(|d| h.join(d).join(file)))
        .filter(|p| p.exists())
        .collect();
    out.push(file.into());
    out
}

fn cli() -> Result<&'static Cli> {
    static CLI: OnceLock<Result<Cli, String>> = OnceLock::new();
    let loaded = CLI.get_or_init(|| {
        let mut why = Vec::new();
        for p in places() {
            // SAFETY: loading IBM's client runs its start-up code and nothing else.
            match unsafe { Library::new(&p) }.and_then(Cli::load) {
                Ok(c) => return Ok(c),
                Err(e) => why.push(e.to_string()),
            }
        }
        Err(why.join("; "))
    });
    loaded.as_ref().map_err(|why| {
        anyhow!(
            "Db2 needs IBM's free client, which was not found on this machine. Put the folder 'clidriver' \
             beside the clearpipe program, or set IBM_DB_HOME to it. The folder is part of IBM's \
             'Data Server Driver for ODBC and CLI' and of the Python package ibm_db ({why})"
        )
    })
}

fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain([0]).collect()
}

/// A handle that is freed when dropped.
struct Owned {
    cli: &'static Cli,
    kind: i16,
    at: Handle,
}

impl Owned {
    fn new(cli: &'static Cli, kind: i16, parent: Option<&Owned>) -> Result<Self> {
        let mut at = null_mut();
        // SAFETY: `parent` is a live handle of the right kind.
        let rc = unsafe { (cli.alloc_handle)(kind, parent.map_or(null_mut(), |p| p.at), &mut at) };
        match (rc, parent) {
            (SUCCESS | SUCCESS_WITH_INFO, _) => Ok(Self { cli, kind, at }),
            (_, Some(p)) => Err(p.error()),
            _ => bail!("the Db2 client did not start"),
        }
    }

    /// What the last call on this handle complained about.
    fn error(&self) -> anyhow::Error {
        let mut all: Vec<String> = Vec::new();
        for i in 1..=5 {
            let (mut state, mut text) = ([0u16; 6], [0u16; 1024]);
            let (mut code, mut length) = (0i32, 0i16);
            // SAFETY: the buffers have the sizes given.
            let rc = unsafe {
                (self.cli.get_diag_rec)(
                    self.kind,
                    self.at,
                    i,
                    state.as_mut_ptr(),
                    &mut code,
                    text.as_mut_ptr(),
                    text.len() as i16,
                    &mut length,
                )
            };
            if rc != SUCCESS && rc != SUCCESS_WITH_INFO {
                break;
            }
            let end = text.iter().position(|c| *c == 0).unwrap_or(text.len());
            let text = String::from_utf16_lossy(&text[..end]);
            // Leave out "[IBM][CLI Driver][DB2/LINUXX8664]".
            let text = text.rsplit_once("] ").map_or(text.as_str(), |(_, t)| t).split_whitespace().collect::<Vec<_>>().join(" ");
            // Says only that there are more messages.
            if !text.is_empty() && !all.contains(&text) && !text.starts_with("CLI0") || i == 1 {
                all.push(text);
            }
        }
        match all.is_empty() {
            true => anyhow!("the Db2 client gave no reason"),
            false => anyhow!("{}", all.join("; ")),
        }
    }

    fn check(&self, rc: i16) -> Result<()> {
        match rc {
            // An UPDATE without rows has "no data".
            SUCCESS | SUCCESS_WITH_INFO | NO_DATA => Ok(()),
            _ => Err(self.error()),
        }
    }
}

impl Drop for Owned {
    fn drop(&mut self) {
        // SAFETY: freed once, and what was made from it is gone.
        unsafe { (self.cli.free_handle)(self.kind, self.at) };
    }
}

/// An open connection.
pub struct Link {
    // Freed in this order.
    dbc: Owned,
    _env: Owned,
    /// The open transaction may have changed something.
    pub changed: Cell<bool>,
}

impl Link {
    pub fn open(settings: &str) -> Result<Self> {
        let cli = cli()?;
        let env = Owned::new(cli, ENV, None)?;
        // SAFETY (here and below): live handles, and pointers to buffers of the sizes given. An
        // attribute that is a number is passed in place of the pointer.
        env.check(unsafe { (cli.set_env_attr)(env.at, ATTR_ODBC_VERSION, 3 as *mut c_void, IS_INTEGER) })?;
        let dbc = Owned::new(cli, DBC, Some(&env))?;
        dbc.check(unsafe { (cli.set_connect_attr)(dbc.at, ATTR_AUTOCOMMIT, null_mut(), IS_INTEGER) })?;
        let mut text = wide(settings);
        let length = i16::try_from(text.len() - 1).context("the connection settings are too long")?;
        dbc.check(unsafe {
            (cli.driver_connect)(dbc.at, null_mut(), text.as_mut_ptr(), length, null_mut(), 0, null_mut(), 0)
        })?;
        Ok(Self { dbc, _env: env, changed: Cell::new(false) })
    }

    pub fn end(&self, commit: bool) -> Result<()> {
        self.changed.set(false);
        self.dbc.check(unsafe { (self.dbc.cli.end_tran)(DBC, self.dbc.at, !commit as i16) })
    }

    pub fn prepare(&self, sql: &str) -> Result<Stmt<'_>> {
        let s = Owned::new(self.dbc.cli, STMT, Some(&self.dbc))?;
        let mut text = wide(sql);
        let length = i32::try_from(text.len() - 1)?;
        s.check(unsafe { (s.cli.prepare)(s.at, text.as_mut_ptr(), length) })?;
        Ok(Stmt(s, PhantomData))
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        let _ = self.end(false);
        unsafe { (self.dbc.cli.disconnect)(self.dbc.at) };
    }
}

/// A column of a result.
pub struct Column {
    pub name: String,
    pub sql_type: i16,
    /// Characters or digits.
    pub size: usize,
    /// Decimals.
    pub digits: i16,
}

/// A prepared statement. It keeps the addresses given to the `bind` methods: those buffers must
/// not move or go away before the statement has run or fetched for the last time.
pub struct Stmt<'a>(Owned, PhantomData<&'a Link>);

impl Stmt<'_> {
    pub fn columns(&self) -> Result<Vec<Column>> {
        let s = &self.0;
        let mut n = 0i16;
        s.check(unsafe { (s.cli.num_result_cols)(s.at, &mut n) })?;
        let mut out = Vec::with_capacity(n as usize);
        for i in 1..=n as u16 {
            let mut name = [0u16; 256];
            let (mut length, mut sql_type, mut digits, mut nullable) = (0i16, 0i16, 0i16, 0i16);
            let mut size: Size = 0;
            s.check(unsafe {
                (s.cli.describe_col)(
                    s.at,
                    i,
                    name.as_mut_ptr(),
                    name.len() as i16,
                    &mut length,
                    &mut sql_type,
                    &mut size,
                    &mut digits,
                    &mut nullable,
                )
            })?;
            let name = String::from_utf16_lossy(&name[..(length as usize).min(name.len() - 1)]);
            out.push(Column { name, sql_type, size: size as usize, digits });
        }
        Ok(out)
    }

    fn set(&self, attribute: i32, value: *mut c_void) -> Result<()> {
        self.0.check(unsafe { (self.0.cli.set_stmt_attr)(self.0.at, attribute, value, IS_INTEGER) })
    }

    /// How many sets of parameters the next execution has.
    pub fn set_rows(&self, rows: usize) -> Result<()> {
        self.set(ATTR_PARAMSET_SIZE, rows as *mut c_void)
    }

    /// Fetch this many rows at once; `fetched` is told how many there were.
    pub fn set_block(&self, rows: usize, fetched: &mut Size) -> Result<()> {
        self.set(ATTR_ROW_ARRAY_SIZE, rows as *mut c_void)?;
        self.0.check(unsafe {
            (self.0.cli.set_stmt_attr)(self.0.at, ATTR_ROWS_FETCHED, (fetched as *mut Size).cast(), 0)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn bind_parameter(
        &self,
        i: usize,
        c_type: i16,
        sql_type: i16,
        size: usize,
        digits: i16,
        at: *mut c_void,
        width: Len,
        lengths: *mut Len,
    ) -> Result<()> {
        let s = &self.0;
        s.check(unsafe {
            (s.cli.bind_parameter)(s.at, i as u16 + 1, 1, c_type, sql_type, size as Size, digits, at, width, lengths)
        })
    }

    pub fn bind_column(&self, i: usize, c_type: i16, at: *mut c_void, width: Len, lengths: *mut Len) -> Result<()> {
        let s = &self.0;
        s.check(unsafe { (s.cli.bind_col)(s.at, i as u16 + 1, c_type, at, width, lengths) })
    }

    pub fn execute(&self) -> Result<()> {
        self.0.check(unsafe { (self.0.cli.execute)(self.0.at) })
    }

    /// Fetch the next row or block; `false` after the last one.
    pub fn fetch(&self) -> Result<bool> {
        let rc = unsafe { (self.0.cli.fetch)(self.0.at) };
        self.0.check(rc)?;
        Ok(rc != NO_DATA)
    }

    /// Part of a value of the current row: whether there is more, and its length or -1 for NULL.
    pub fn get_data(&self, i: usize, c_type: i16, at: *mut c_void, bytes: Len) -> Result<(bool, Len)> {
        let mut length: Len = 0;
        let rc = unsafe { (self.0.cli.get_data)(self.0.at, i as u16 + 1, c_type, at, bytes, &mut length) };
        self.0.check(rc)?;
        // -4: the client does not know the length yet.
        let more = rc == SUCCESS_WITH_INFO && (length == -4 || length > bytes - 2);
        Ok((more, length))
    }

    pub fn changed_rows(&self) -> Result<Len> {
        let mut n: Len = 0;
        self.0.check(unsafe { (self.0.cli.row_count)(self.0.at, &mut n) })?;
        Ok(n)
    }
}
