use std::{env, path::PathBuf, process::Command};

fn main() {
    println!("cargo:rerun-if-env-changed=REDIS_INCLUDE");
    let include = env::var_os("REDIS_INCLUDE")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let dir = PathBuf::from("../../redis-module");
            let status = Command::new("make")
                .current_dir(&dir)
                .arg("build/redismodule.h")
                .status()
                .expect("run make to fetch redismodule.h");
            assert!(status.success(), "failed to fetch redismodule.h");
            dir.join("build")
        });
    println!(
        "cargo:rerun-if-changed={}",
        include.join("redismodule.h").display()
    );
    println!("cargo:rerun-if-changed=src/shim.c");
    cc::Build::new()
        .include(include)
        .file("src/shim.c")
        .compile("redis_shim");
}
