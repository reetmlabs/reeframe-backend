// The binary finds libreeflow through an rpath: the SDK's library folder,
// which vms-media passes on, or REEFRAME_REEFLOW_RPATH for packages, which
// put the libraries in /usr/lib/reeframe/reeflow.
fn main() {
    println!("cargo:rerun-if-env-changed=DEP_VMS_MEDIA_REEFLOW_LIB");
    println!("cargo:rerun-if-env-changed=REEFRAME_REEFLOW_RPATH");
    let rpath = std::env::var("REEFRAME_REEFLOW_RPATH")
        .or_else(|_| std::env::var("DEP_VMS_MEDIA_REEFLOW_LIB"));
    if let Ok(rpath) = rpath {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{rpath}");
    }
}
