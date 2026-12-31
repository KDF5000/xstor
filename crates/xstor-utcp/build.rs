use std::env;
use std::path::Path;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=src/mlx5_shim.c");
    if cfg!(target_os = "linux") && Path::new("/usr/include/infiniband/verbs.h").exists() {
        let out_dir = env::var("OUT_DIR").expect("OUT_DIR");
        let obj = format!("{}/mlx5_shim.o", out_dir);
        let lib = format!("{}/libmlx5_shim.a", out_dir);
        let status = Command::new("gcc")
            .args(["-O3", "-fPIC", "-Wall", "-c", "src/mlx5_shim.c", "-o", &obj])
            .status()
            .expect("invoke gcc for mlx5_shim.c");
        assert!(status.success(), "gcc failed compiling src/mlx5_shim.c");

        let status = Command::new("ar")
            .args(["rcs", &lib, &obj])
            .status()
            .expect("invoke ar for libmlx5_shim.a");
        assert!(status.success(), "ar failed archiving libmlx5_shim.a");

        println!("cargo:rustc-link-search=native={}", out_dir);
        println!("cargo:rustc-link-lib=static=mlx5_shim");
        println!("cargo:rustc-link-lib=ibverbs");
        println!("cargo:rustc-cfg=has_mlx5_ibverbs");
    }
}
