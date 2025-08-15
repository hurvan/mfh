use std::{env, fs, path::PathBuf, process::Command};

fn main() -> anyhow::Result<()> {
    let out_dir = PathBuf::from(env::var("OUT_DIR")?);
    let schema_dir = PathBuf::from("schemas");


    let status = Command::new("flatc")
        .args([
            "--rust",
            "--filename-suffix",
            "_generated",
            "--gen-object-api",
            "-o",
            out_dir.to_str().unwrap(),
            schema_dir.join("ev44.fbs").to_str().unwrap(),
            schema_dir.join("da00.fbs").to_str().unwrap(),
        ])
        .status()?;
    if !status.success() {
        panic!("flatc failed (is it installed and on PATH?)");
    }

    println!("cargo:rerun-if-changed=schemas/ev44.fbs");
    println!("cargo:rerun-if-changed=schemas/da00.fbs");
    Ok(())
}

