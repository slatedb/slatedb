use std::env;

fn main() {
    println!("cargo::rerun-if-changed=build.rs");

    if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        // Set a relocatable install name so macOS callers can resolve the dylib via rpath.
        println!("cargo::rustc-cdylib-link-arg=-Wl,-install_name,@rpath/libslatedb_uniffi.dylib");
    }
}
