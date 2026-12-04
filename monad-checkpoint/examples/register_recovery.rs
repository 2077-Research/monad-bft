//! Register a weighted WAN recovery committee. A count alone uses equal weights.
use anyhow::{ensure, Context, Result};

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let path = args.next().context("committee directory required")?;
    let mode = args.next().context("validator count or --weights required")?;
    let weights = if mode == "--weights" {
        args.map(|value| value.parse()).collect::<Result<Vec<u64>, _>>()?
    } else {
        let n: u16 = mode.parse()?;
        ensure!(args.next().is_none(), "unexpected arguments after validator count");
        vec![1; usize::from(n)]
    };
    monad_checkpoint::control::setup(std::path::Path::new(&path), &weights)
}
