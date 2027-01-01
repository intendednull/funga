#[cfg(target_os = "linux")]
mod app;

#[cfg(target_os = "linux")]
fn main() -> Result<(), funga_mycena::WindowError> {
    app::run()
}

#[cfg(not(target_os = "linux"))]
fn main() {}
