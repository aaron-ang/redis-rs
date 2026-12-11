//! Compile Redis' long double arithmetic (`src/long_double.c`), which
//! `INCRBYFLOAT` and `INCREX` use. It needs only a C compiler.

fn main() {
    println!("cargo:rerun-if-changed=src/long_double.c");
    cc::Build::new()
        .file("src/long_double.c")
        .warnings(true)
        .compile("long_double");
}
