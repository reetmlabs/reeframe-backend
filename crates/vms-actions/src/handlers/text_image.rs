//! Watermark text drawn to an RGBA image with the embedded DejaVu Sans font:
//! white glyphs with a black outline, so the text reads on any footage.

use ab_glyph::{Font, FontRef, PxScale, ScaleFont};

/// DejaVu Sans; its licence is in `assets/DejaVuSans-LICENSE.txt`.
static FONT: &[u8] = include_bytes!("../../assets/DejaVuSans.ttf");

/// An RGBA image, `width * height * 4` bytes, not premultiplied.
#[derive(Debug)]
pub(crate) struct TextImage {
    pub width: u32,
    pub height: u32,
    pub rgba: Vec<u8>,
}

/// Font size in pixels for `points`, at 72 dpi as GStreamer's textoverlay drew it.
pub(crate) fn points_to_px(points: u32) -> f32 {
    points.clamp(4, 512) as f32
}

/// Draws `text` at `px` pixels per em; one line per `\n`. `None` when nothing
/// would be visible.
pub(crate) fn render(text: &str, px: f32) -> Option<TextImage> {
    let font = FontRef::try_from_slice(FONT).expect("embedded font parses");
    let scaled = font.as_scaled(PxScale::from(px));
    let outline = (px / 16.0).ceil().max(1.0) as i32;
    let line_height = scaled.height() + scaled.line_gap();
    let lines: Vec<&str> = text.lines().collect();

    // Glyph positions first, to size the image.
    let mut glyphs = Vec::new();
    let mut width = 0f32;
    for (row, line) in lines.iter().enumerate() {
        let mut caret = 0f32;
        let mut last = None;
        for c in line.chars() {
            let id = scaled.glyph_id(c);
            if let Some(prev) = last {
                caret += scaled.kern(prev, id);
            }
            glyphs.push(id.with_scale_and_position(
                scaled.scale(),
                ab_glyph::point(caret, scaled.ascent() + row as f32 * line_height),
            ));
            caret += scaled.h_advance(id);
            last = Some(id);
        }
        width = width.max(caret);
    }
    let pad = outline as u32;
    let w = width.ceil() as u32 + 2 * pad;
    let h = (lines.len() as f32 * line_height).ceil() as u32 + 2 * pad;
    if glyphs.is_empty() {
        return None;
    }

    let mut fill = vec![0f32; (w * h) as usize];
    for glyph in glyphs {
        let Some(outlined) = font.outline_glyph(glyph) else {
            continue;
        };
        let b = outlined.px_bounds();
        outlined.draw(|x, y, c| {
            let x = b.min.x as i32 + x as i32 + outline;
            let y = b.min.y as i32 + y as i32 + outline;
            if (0..w as i32).contains(&x) && (0..h as i32).contains(&y) {
                let i = (y as u32 * w + x as u32) as usize;
                fill[i] = (fill[i] + c).min(1.0);
            }
        });
    }
    if fill.iter().all(|&c| c == 0.0) {
        return None;
    }

    // The outline is the fill spread by `outline` pixels in every direction.
    let mut edge = vec![0f32; fill.len()];
    for y in 0..h as i32 {
        for x in 0..w as i32 {
            let mut m = 0f32;
            for dy in -outline..=outline {
                for dx in -outline..=outline {
                    let (sx, sy) = (x + dx, y + dy);
                    if (0..w as i32).contains(&sx) && (0..h as i32).contains(&sy) {
                        m = m.max(fill[(sy as u32 * w + sx as u32) as usize]);
                    }
                }
            }
            edge[(y as u32 * w + x as u32) as usize] = m;
        }
    }

    let mut rgba = Vec::with_capacity(fill.len() * 4);
    for (f, e) in fill.iter().zip(&edge) {
        // White fill over the black outline.
        let a = f + e * (1.0 - f);
        let v = if a > 0.0 { (255.0 * f / a) as u8 } else { 0 };
        rgba.extend_from_slice(&[v, v, v, (255.0 * a).round() as u8]);
    }
    Some(TextImage {
        width: w,
        height: h,
        rgba,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opaque(img: &TextImage) -> impl Iterator<Item = &[u8]> {
        img.rgba.chunks(4).filter(|p| p[3] == 255)
    }

    #[test]
    fn text_is_white_with_a_black_outline() {
        let img = render("cam 1 | 2026-12-12", 24.0).unwrap();
        assert_eq!(img.rgba.len(), (img.width * img.height * 4) as usize);
        assert!(img.width > img.height * 5, "{}x{}", img.width, img.height);
        assert!(opaque(&img).any(|p| p[0] == 255));
        assert!(opaque(&img).any(|p| p[0] == 0));
        // The corners are clear.
        assert_eq!(img.rgba[3], 0);
        assert_eq!(img.rgba[img.rgba.len() - 1], 0);
    }

    #[test]
    fn each_line_adds_height_and_size_scales() {
        let one = render("cam", 20.0).unwrap();
        let two = render("cam\nlobby", 20.0).unwrap();
        let big = render("cam", 40.0).unwrap();
        assert!(two.height > one.height * 3 / 2);
        assert!(big.width > one.width * 3 / 2);
    }

    #[test]
    fn blank_text_draws_nothing() {
        assert!(render("", 20.0).is_none());
        assert!(render("   ", 20.0).is_none());
    }
}
