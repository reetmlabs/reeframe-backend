// Binaries and tests find libreeflow, and the FFmpeg libraries beside it, in
// the SDK's library folder through an rpath. The folder is passed on to
// crates that depend on vms-media as DEP_VMS_MEDIA_REEFLOW_LIB.
fn main() {
    println!("cargo:rerun-if-env-changed=DEP_REEFLOW_LIB");
    if let Ok(lib) = std::env::var("DEP_REEFLOW_LIB") {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{lib}");
        println!("cargo:reeflow_lib={lib}");
    }
}
