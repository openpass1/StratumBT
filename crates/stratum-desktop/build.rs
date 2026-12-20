fn main() {
    let config = slint_build::CompilerConfiguration::new().with_style("fluent".into());
    slint_build::compile_with_config("ui/app.slint", config).unwrap();
    #[cfg(windows)]
    windows_resources();
}

// Use the window's SVG for Explorer and taskbar icons as well. ICO directory
// entries refer to embedded PNGs (a zero width/height encodes 256px).
#[cfg(windows)]
fn windows_resources() {
    use resvg::{tiny_skia, usvg};
    let tree =
        usvg::Tree::from_data(include_bytes!("ui/icons/shardis.svg"), &Default::default()).unwrap();
    let sizes = [16, 20, 24, 32, 40, 48, 64, 128, 256];
    let mut ico = vec![0, 0, 1, 0, sizes.len() as u8, 0];
    let mut payload = Vec::new();
    for size in sizes {
        let mut pixels = tiny_skia::Pixmap::new(size, size).unwrap();
        let scale = size as f32 / tree.size().width();
        resvg::render(
            &tree,
            tiny_skia::Transform::from_scale(scale, scale),
            &mut pixels.as_mut(),
        );
        let image = pixels.encode_png().unwrap();
        let offset = 6 + 16 * sizes.len() + payload.len();
        ico.extend([size as u8, size as u8, 0, 0, 1, 0, 32, 0]);
        ico.extend((image.len() as u32).to_le_bytes());
        ico.extend((offset as u32).to_le_bytes());
        payload.extend(image);
    }
    ico.extend(payload);
    let path = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap()).join("shardis.ico");
    std::fs::write(&path, ico).unwrap();
    winresource::WindowsResource::new()
        .set("ProductName", "Shardis")
        .set("FileDescription", "Shardis")
        .set("OriginalFilename", "shardis.exe")
        .set_icon(path.to_str().unwrap())
        .compile()
        .unwrap();
}
