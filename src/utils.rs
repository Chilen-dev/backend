use std::{fs::create_dir_all, io::Write, path::Path};

use atomic_write_file::AtomicWriteFile;
use log::error;

pub fn init_dir(dir: &Path, readonly_ok: bool) -> Result<(), String> {
    if !dir.is_dir()
        && let Err(e) = create_dir_all(dir)
    {
        let msg = format!("Could not create directory at {dir:?}: {e}");
        error!("{msg}");
        return Err(msg);
    } else if !readonly_ok {
        let perms = match dir.metadata() {
            Ok(md) => md.permissions(),
            Err(e) => {
                let msg = format!("Could not read the metadata of {dir:?}: {e}");
                error!("{msg}");
                return Err(msg);
            }
        };
        if perms.readonly() {
            let msg = format!("The directory {dir:?} is readonly");
            error!("{msg}");
            return Err(msg);
        }
    }
    Ok(())
}

/// Replaces `path` with `bytes` atomically: the target keeps its previous contents until the
/// new bytes are fully on disk, so an interrupted write cannot leave a truncated file behind.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut file = AtomicWriteFile::open(path)?;
    file.write_all(bytes)?;
    file.commit()
}
