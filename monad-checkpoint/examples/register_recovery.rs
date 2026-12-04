//! Create the fixed equal-stake control registration used by the local fault trial.
use anyhow::{Context, Result};
fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().context("committee directory required")?;
    let n: usize = args
        .next()
        .context("validator count required")?
        .into_string()
        .ok()
        .context("invalid count")?
        .parse()?;
    monad_checkpoint::control::setup(std::path::Path::new(&path), &vec![1; n])
}
