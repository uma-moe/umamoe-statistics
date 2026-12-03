#![allow(non_snake_case)]

mod cli;
mod r2;
mod resources;
mod statistics;
mod storage;

fn main() -> anyhow::Result<()> {
    cli::run()
}
