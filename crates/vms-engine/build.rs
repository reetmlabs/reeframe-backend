// Tests find libreeflow through an rpath to the SDK's library folder, which
// vms-media passes on.
fn main() {
    println!("cargo:rerun-if-env-changed=DEP_VMS_MEDIA_REEFLOW_LIB");
    if let Ok(lib) = std::env::var("DEP_VMS_MEDIA_REEFLOW_LIB") {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{lib}");
    }
}
