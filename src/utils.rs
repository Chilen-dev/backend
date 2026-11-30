use std::{fs::create_dir_all, path::Path};

use log::error;

pub fn init_dir(dir: &Path, readonly_ok: bool) -> Result<(), String> {
    if !dir.is_dir()
        && let Err(e) = create_dir_all(&dir)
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
