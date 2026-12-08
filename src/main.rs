#![allow(non_snake_case)]

mod cli;
mod resources;
mod statistics;
mod storage;

pub(crate) use umamoe_statistics_generator::r2;

fn main() -> anyhow::Result<()> {
    cli::run()
}
