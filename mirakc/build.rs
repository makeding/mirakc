pub fn main() {
    let library = pkg_config::Config::new()
        .atleast_version("0.6.1")
        .cargo_metadata(false)
        .probe("libaribtlv")
        .unwrap();
    let mut build = cc::Build::new();
    build.cpp(true).std("c++20");
    for path in &library.include_paths {
        build.include(path);
    }
    for file in ["main.cpp", "filter.cpp", "record.cpp"] {
        let path = format!("../mirakc-tlv/{file}");
        println!("cargo:rerun-if-changed={path}");
        build.file(path);
    }
    println!("cargo:rerun-if-changed=../mirakc-tlv/mirakc_tlv.h");
    println!("cargo:rerun-if-changed=../mirakc-tlv/filter.hpp");
    println!("cargo:rerun-if-changed=../mirakc-tlv/record.hpp");
    build.compile("mirakc_tlv");
    pkg_config::Config::new()
        .atleast_version("0.6.1")
        .probe("libaribtlv")
        .unwrap();
    let gitcl = vergen_gitcl::Gitcl::builder()
        .sha(false) // full SHA
        .build();
    vergen_gitcl::Emitter::default()
        .add_instructions(&gitcl)
        .unwrap()
        .emit()
        .unwrap();
}
