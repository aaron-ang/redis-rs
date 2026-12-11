//! `LOLWUT`, as Redis 8.12's `lolwut.c`: the computer art of each Redis
//! release since 5, picked with `VERSION`, or this release's own.
//!
//! The art is random, as Redis draws it with `rand()`, so only its shape
//! and its text match Redis', not its pixels.

use std::f64::consts::{FRAC_PI_2, FRAC_PI_4};
use std::fmt::Write as _;

use anyhow::Result;
use bytes::Bytes;

use super::clients::REDIS_VERSION;
use crate::data::string2ll;
use crate::network::args::is_option;
use crate::types::RedisError;

/// The largest number C's `rand()` returns with glibc.
const RAND_MAX: u32 = 0x7fff_ffff;

/// A source of random numbers in C's `rand()` range, which Redis' art
/// draws on.
struct Rand(u64);

impl Rand {
    /// Seeded at random: each `std` hasher state has new random keys.
    fn new() -> Self {
        use std::hash::BuildHasher;
        Self(std::hash::RandomState::new().hash_one(0u8) | 1)
    }

    /// The next number, from 0 to `RAND_MAX`, by xorshift64*.
    fn next(&mut self) -> i32 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        let bits = self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 33;
        i32::try_from(bits).unwrap_or(0)
    }
}

/// A canvas of pixels, each a color number, as Redis' `lwCanvas`.
struct Canvas {
    width: i32,
    height: i32,
    pixels: Vec<u8>,
}

impl Canvas {
    fn new(width: i32, height: i32, color: u8) -> Self {
        let len = usize::try_from(width).unwrap_or(0) * usize::try_from(height).unwrap_or(0);
        Self {
            width,
            height,
            pixels: vec![color; len],
        }
    }

    fn index(&self, x: i32, y: i32) -> Option<usize> {
        if x < 0 || x >= self.width || y < 0 || y >= self.height {
            return None;
        }
        usize::try_from(x + y * self.width).ok()
    }

    fn draw_pixel(&mut self, x: i32, y: i32, color: u8) {
        if let Some(i) = self.index(x, y) {
            self.pixels[i] = color;
        }
    }

    fn pixel(&self, x: i32, y: i32) -> u8 {
        self.index(x, y).map_or(0, |i| self.pixels[i])
    }

    /// Bresenham's line, as Redis' `lwDrawLine`.
    fn draw_line(&mut self, mut x1: i32, mut y1: i32, x2: i32, y2: i32, color: u8) {
        let dx = (x2 - x1).abs();
        let dy = (y2 - y1).abs();
        let sx = if x1 < x2 { 1 } else { -1 };
        let sy = if y1 < y2 { 1 } else { -1 };
        let mut err = dx - dy;
        loop {
            self.draw_pixel(x1, y1, color);
            if x1 == x2 && y1 == y2 {
                break;
            }
            let e2 = err * 2;
            if e2 > -dy {
                err -= dy;
                x1 += sx;
            }
            if e2 < dx {
                err += dx;
                y1 += sy;
            }
        }
    }

    /// A square centered on `x`, `y`, turned by `angle`, as Redis'
    /// `lwDrawSquare`, with its single precision floats.
    // As in Redis, coordinates are truncated to whole pixels.
    // Redis' own approximation of SQRT(2), and its rounding.
    #[allow(clippy::cast_possible_truncation, clippy::approx_constant)]
    fn draw_square(&mut self, x: i32, y: i32, size: f32, angle: f32, color: u8) {
        // A square in a circle of radius 1 has sides of SQRT(2).
        let size = (f64::from(size) / 1.414_213_562_3) as f32;
        let size = f64::from(size).round() as f32;
        let mut k = (FRAC_PI_4 + f64::from(angle)) as f32;
        let mut px = [0; 4];
        let mut py = [0; 4];
        for j in 0..4 {
            px[j] = (f64::from(k).sin() * f64::from(size) + f64::from(x)).round() as i32;
            py[j] = (f64::from(k).cos() * f64::from(size) + f64::from(y)).round() as i32;
            k = (f64::from(k) + FRAC_PI_2) as f32;
        }
        for j in 0..4 {
            self.draw_line(px[j], py[j], px[(j + 1) % 4], py[(j + 1) % 4], color);
        }
    }
}

/// The reply to `LOLWUT [VERSION version] [argument ...]`, as Redis'
/// `lolwutCommand`: the art of Redis 5, 6 or 8, or for any other version
/// just this release's.
///
/// # Errors
/// If the version, or an argument the art takes as a number, is not one.
pub(super) fn lolwut(args: &[Bytes]) -> Result<Vec<u8>> {
    let mut args = args;
    let mut version = None;
    if args.len() >= 2 && is_option(&args[0], b"version") {
        // As Redis prints it with `%u`.
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let major = number(&args[1])? as u32;
        version = Some(major);
        args = &args[2..];
    }
    let mut rand = Rand::new();
    let art = match version.unwrap_or(8) {
        5 => schotter(args, &mut rand)?,
        6 => skyline(args, &mut rand)?,
        8 => poem(args, &mut rand),
        _ => format!("Redis ver. {REDIS_VERSION}\n"),
    };
    Ok(art.into_bytes())
}

/// An argument as Redis' `getLongFromObjectOrReply` reads it.
fn number(arg: &[u8]) -> Result<i64> {
    std::str::from_utf8(arg)
        .ok()
        .and_then(string2ll)
        .ok_or_else(|| RedisError::InvalidInteger.into())
}

/// The `n`th argument as a number, or `default` if there is none.
fn number_or(args: &[Bytes], n: usize, default: i64) -> Result<i64> {
    args.get(n).map_or(Ok(default), |arg| number(arg))
}

/// The clamped value, which fits `i32`.
fn clamp(value: i64, max: i64) -> i32 {
    i32::try_from(value.clamp(1, max)).unwrap_or(1)
}

// LOLWUT VERSION 5 [columns] [squares-per-row] [squares-per-col]
/// Georg Nees' Schotter, as Redis' `lolwut5Command`, drawn in Braille.
fn schotter(args: &[Bytes], rand: &mut Rand) -> Result<String> {
    let cols = clamp(number_or(args, 0, 66)?, 1000);
    let per_row = clamp(number_or(args, 1, 8)?, 200);
    let per_col = clamp(number_or(args, 2, 12)?, 200);
    let canvas = draw_schotter(cols, per_row, per_col, rand);
    let mut text = render_braille(&canvas);
    let _ = write!(
        text,
        "\nGeorg Nees - schotter, plotter on paper, 1968. Redis ver. {REDIS_VERSION}\n"
    );
    Ok(text)
}

/// As Redis' `lwDrawSchotter`, with its single precision floats.
// As in Redis, the small whole numbers here are exact as floats, and
// positions are truncated to whole pixels.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::similar_names
)]
fn draw_schotter(cols: i32, per_row: i32, per_col: i32, rand: &mut Rand) -> Canvas {
    let width = cols * 2;
    let padding = if width > 4 { 2 } else { 0 };
    let side = (width - padding * 2) as f32 / per_row as f32;
    let height = (side * per_col as f32 + (padding * 2) as f32) as i32;
    let mut canvas = Canvas::new(width, height, 0);
    let random =
        |rand: &mut Rand, y: i32| rand.next() as f32 / RAND_MAX as f32 / per_col as f32 * y as f32;
    for y in 0..per_col {
        for x in 0..per_row {
            let mut sx = (x as f32 * side + side / 2.0 + padding as f32) as i32;
            let mut sy = (y as f32 * side + side / 2.0 + padding as f32) as i32;
            // Turned and moved more at random further down.
            let mut angle = 0.0;
            if y > 1 {
                let mut r1 = random(rand, y);
                let mut r2 = random(rand, y);
                let mut r3 = random(rand, y);
                if rand.next() % 2 != 0 {
                    r1 = -r1;
                }
                if rand.next() % 2 != 0 {
                    r2 = -r2;
                }
                if rand.next() % 2 != 0 {
                    r3 = -r3;
                }
                angle = r1;
                sx = (sx as f32 + r2 * side / 3.0) as i32;
                sy = (sy as f32 + r3 * side / 3.0) as i32;
            }
            canvas.draw_square(sx, sy, side, angle, 1);
        }
    }
    canvas
}

/// The canvas in Braille, each character two pixels wide and four tall,
/// as Redis 5's `renderCanvas`.
fn render_braille(canvas: &Canvas) -> String {
    let mut text = String::new();
    for y in (0..canvas.height).step_by(4) {
        for x in (0..canvas.width).step_by(2) {
            let dots = [
                (x, y),
                (x, y + 1),
                (x, y + 2),
                (x + 1, y),
                (x + 1, y + 1),
                (x + 1, y + 2),
                (x, y + 3),
                (x + 1, y + 3),
            ];
            let mut byte = 0;
            for (bit, (px, py)) in dots.into_iter().enumerate() {
                if canvas.pixel(px, py) != 0 {
                    byte |= 1 << bit;
                }
            }
            text.push(char::from_u32(0x2800 + byte).unwrap_or(' '));
        }
        // As Redis, which compares the row to the last pixel row.
        if y != canvas.height - 1 {
            text.push('\n');
        }
    }
    text
}

// LOLWUT VERSION 6 [columns] [rows]
/// A city skyline, as Redis' `lolwut6Command`, in terminal colors.
fn skyline(args: &[Bytes], rand: &mut Rand) -> Result<String> {
    let cols = clamp(number_or(args, 0, 80)?, 1000);
    let rows = clamp(number_or(args, 1, 20)?, 1000);
    let mut canvas = Canvas::new(cols, rows, 3);
    draw_skyline(&mut canvas, rand);
    let mut text = String::new();
    for y in 0..canvas.height {
        for x in 0..canvas.width {
            // Both colors are set, for a more even look across terminals.
            let color = match canvas.pixel(x, y) {
                1 => "0;90;100m",
                2 => "0;37;47m",
                3 => "0;97;107m",
                _ => "0;30;40m",
            };
            let _ = write!(text, "\x1b[{color} \x1b[0m");
        }
        if y != canvas.height - 1 {
            text.push('\n');
        }
    }
    let _ = write!(
        text,
        "\nDedicated to the 8 bit game developers of past and present.\n\
         Original 8 bit image from Plaguemon by hikikomori. Redis ver. {REDIS_VERSION}\n"
    );
    Ok(text)
}

/// One building of the skyline, as Redis' `struct skyscraper`.
struct Skyscraper {
    xoff: i32,
    width: i32,
    height: i32,
    windows: bool,
    color: u8,
}

/// As Redis' `generateSkyscraper`: windows are one of the two grays, at
/// random.
fn draw_skyscraper(canvas: &mut Canvas, si: &Skyscraper, rand: &mut Rand) {
    let start_y = canvas.height - 1;
    let end_y = start_y - si.height + 1;
    for y in (end_y..=start_y).rev() {
        for x in si.xoff..si.xoff + si.width {
            // The roof is four pixels narrower.
            if y == end_y && (x <= si.xoff + 1 || x >= si.xoff + si.width - 2) {
                continue;
            }
            let mut color = si.color;
            // Windows, away from the walls, two pixels wide and one tall,
            // as terminal pixels are not square.
            if si.windows
                && x > si.xoff + 1
                && x < si.xoff + si.width - 2
                && y > end_y + 1
                && y < start_y - 1
            {
                let rel_x = x - (si.xoff + 1);
                let rel_y = y - (end_y + 1);
                if (rel_x / 2) % 2 != 0 && rel_y % 2 != 0 {
                    loop {
                        color = if rand.next() % 2 == 0 { 1 } else { 2 };
                        if color != si.color {
                            break;
                        }
                    }
                    // Both pixels of a window have its color.
                    if rel_x % 2 != 0 {
                        color = canvas.pixel(x - 1, y);
                    }
                }
            }
            canvas.draw_pixel(x, y, color);
        }
    }
}

/// As Redis' `generateSkyline`: lighter buildings behind, then darker
/// ones with windows in front.
fn draw_skyline(canvas: &mut Canvas, rand: &mut Rand) {
    let height = canvas.height;
    for color in [2, 1] {
        let mut offset = -10;
        while offset < canvas.width {
            offset += rand.next() % 8;
            let width = 10 + rand.next() % 9;
            let tall = if color == 2 {
                height / 2 + (rand.next() % height) / 2
            } else {
                height / 2 + (rand.next() % height) / 3
            };
            let si = Skyscraper {
                xoff: offset,
                width,
                height: tall,
                windows: false,
                color,
            };
            draw_skyscraper(canvas, &si, rand);
            offset += if color == 2 { width / 2 } else { width + 1 };
        }
    }
    let mut offset = -10;
    while offset < canvas.width {
        offset += rand.next() % 8;
        let mut width = 5 + rand.next() % 14;
        if width % 4 != 0 {
            width += width % 3;
        }
        let si = Skyscraper {
            xoff: offset,
            width,
            height: height / 3 + (rand.next() % height) / 2,
            windows: true,
            color: 0,
        };
        draw_skyscraper(canvas, &si, rand);
        offset += width + 5;
    }
}

/// A verse of Balestrini's TAPE MARK I, with the meters and the source
/// that decide which verse may follow it.
struct Verse {
    en: &'static str,
    it: &'static str,
    first: [u8; 3],
    second: [u8; 3],
    group: u8,
}

const fn verse(
    en: &'static str,
    it: &'static str,
    first: [u8; 3],
    second: [u8; 3],
    group: u8,
) -> Verse {
    Verse {
        en,
        it,
        first,
        second,
        group,
    }
}

/// The verses, from the Diary of Hiroshima by Michihito Hachiya, The
/// Mystery of the Elevator by Paul Goldwin, and the Tao Te Ching.
const VERSES: [Verse; 15] = [
    verse(
        " The blinding / globe / of fire ",
        " l accecante   /  globo  /  di fuoco  ",
        *b"1/4",
        *b"2/3",
        1,
    ),
    verse(
        " It expands / rapidly ",
        " si espande   /  rapidamente  ",
        *b"1/2",
        *b"3/4",
        1,
    ),
    verse(
        " Thirty times / brighter / than the sun ",
        " trenta volte  / piu luminoso  / del sole ",
        *b"2/3",
        *b"2/4",
        1,
    ),
    verse(
        " When it reaches / the stratosphere ",
        " quando  raggiunge / la stratosfera  ",
        *b"3/4",
        *b"1/2",
        1,
    ),
    verse(
        " The summit / of the cloud ",
        " la  sommita  /  della nuvola ",
        *b"1/3",
        *b"2/3",
        1,
    ),
    verse(
        " Assumes / the well-known shape / of a mushroom ",
        " assume   / la ben nota forma  / di fungo ",
        *b"2/4",
        *b"3/4",
        1,
    ),
    verse(
        " The head / pressed / upon the shoulder ",
        " la testa / premuta  / sulla spalla  ",
        *b"1/4",
        *b"2/4",
        2,
    ),
    verse(
        " The hair / between the lips ",
        " i  capelli   /  tra le labbra ",
        *b"1/4",
        *b"2/4",
        2,
    ),
    verse(
        " They lay / motionless / without speaking ",
        " giacquero  /   immobili / senza parlare ",
        *b"2/3",
        *b"2/3",
        2,
    ),
    verse(
        " Till he moved / his fingers / slowly ",
        " finche non mosse  /  le dita  / lentamente    ",
        *b"3/4",
        *b"1/3",
        2,
    ),
    verse(
        " Trying / to grasp ",
        " cercando / di afferrare  ",
        *b"3/4",
        *b"1/2",
        2,
    ),
    verse(
        " While the multitude / of things / comes into being ",
        " mentre la moltitudine  /  delle cose  /   accade   ",
        *b"1/2",
        *b"1/2",
        3,
    ),
    verse(
        " I envisage / their return ",
        " io contemplo  /  il loro ritorno    ",
        *b"2/3",
        *b"3/4",
        3,
    ),
    verse(
        " Although / things / flourish ",
        " malgrado / che le cose  /  fioriscano    ",
        *b"1/2",
        *b"2/3",
        3,
    ),
    verse(
        " They all return / to / their roots ",
        " esse tornano  / tutte    / alla loro radice   ",
        *b"2/3",
        *b"1/4",
        3,
    ),
];

/// The most verses a stanza has.
const STANZA_MAX: usize = 10;

// LOLWUT [EN|IT]
/// A stanza of TAPE MARK I, as Redis' `lolwut8Command`, in English, or
/// with `IT` in Balestrini's Italian.
fn poem(args: &[Bytes], rand: &mut Rand) -> String {
    let english = !args.first().is_some_and(|arg| is_option(arg, b"it"));
    let mut verses: Vec<&Verse> = VERSES.iter().collect();
    // Fisher-Yates, as Redis shuffles them.
    for i in (1..verses.len()).rev() {
        let j = usize::try_from(rand.next()).unwrap_or(0) % (i + 1);
        verses.swap(i, j);
    }
    // Each verse after the first takes up a meter of the one before, and
    // comes from another source.
    let mut stanza: Vec<&Verse> = Vec::with_capacity(STANZA_MAX);
    while stanza.len() < STANZA_MAX {
        let fits = |verse: &&Verse| {
            stanza.last().is_none_or(|last| {
                (verse.first[0] == last.second[0]
                    || verse.first[2] == last.second[0]
                    || verse.first[2] == last.second[2])
                    && verse.group != last.group
            })
        };
        let Some(i) = verses.iter().position(fits) else {
            break;
        };
        stanza.push(verses.remove(i));
    }
    let mut text = String::new();
    for verse in stanza {
        text.push_str(if english { verse.en } else { verse.it });
        text.push('\n');
    }
    let mut text = text.to_ascii_uppercase().replace('/', " ");
    let _ = write!(
        text,
        "\nIn 1961, Nanni Balestrini created one of the first computer-generated poems, \
         TAPE MARK I, using an IBM 7090 mainframe. Each execution combined verses from three \
         literary sources following algorithmic rules based on metrical compatibility and \
         group constraints. This LOLWUT command reproduces Balestrini's original algorithm, \
         generating new stanzas through the same computational poetry process described in \
         Almanacco Letterario Bompiani, 1962.\n\n\
         https://en.wikipedia.org/wiki/Digital_poetry\n\
         https://www.youtube.com/watch?v=8i7uFCK7G0o (English subs)\n\n\
         Use: LOLWUT IT for the original Italian output. Redis ver. {REDIS_VERSION}\n"
    );
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(args: &[&str]) -> Result<String> {
        let args: Vec<Bytes> = args.iter().map(|a| Bytes::from(a.to_string())).collect();
        Ok(String::from_utf8(lolwut(&args)?).unwrap())
    }

    #[test]
    fn other_versions_print_only_the_release() {
        assert_eq!(run(&["VERSION", "7"]).unwrap(), "Redis ver. 8.12.0\n");
        assert_eq!(run(&["version", "1", "x"]).unwrap(), "Redis ver. 8.12.0\n");
        // As Redis prints a negative version with `%u`.
        assert_eq!(run(&["VERSION", "-1"]).unwrap(), "Redis ver. 8.12.0\n");
        // Redis casts to 32 bits, so this is version 5.
        assert!(run(&["VERSION", "4294967301"])
            .unwrap()
            .contains("schotter"));
    }

    #[test]
    fn a_version_or_size_that_is_not_a_number_is_refused() {
        let error = "ERR value is not an integer or out of range";
        assert_eq!(run(&["VERSION", "x"]).unwrap_err().to_string(), error);
        assert_eq!(
            run(&["VERSION", "5", "1.5"]).unwrap_err().to_string(),
            error
        );
        assert_eq!(
            run(&["VERSION", "6", "10", " 2"]).unwrap_err().to_string(),
            error
        );
    }

    #[test]
    fn version_5_draws_schotter_in_braille() {
        let art = run(&["VERSION", "5", "10", "2", "3"]).unwrap();
        let (drawing, footer) = art.split_once("\nGeorg Nees").unwrap();
        assert_eq!(
            footer,
            " - schotter, plotter on paper, 1968. Redis ver. 8.12.0\n"
        );
        // 20 pixels wide, 2 squares of 8 per row; 3 rows of them, padded,
        // are 28 tall: 7 lines of 10 characters.
        // Redis ends the last line too, as it is not the last pixel row.
        let lines: Vec<&str> = drawing.lines().collect();
        assert_eq!(lines.len(), 7);
        assert!(drawing.ends_with('\n'));
        for line in lines {
            assert_eq!(line.chars().count(), 10);
            assert!(line.chars().all(|c| ('\u{2800}'..='\u{28ff}').contains(&c)));
        }
        // The squares of the first rows are not moved: they are drawn.
        assert!(drawing.chars().any(|c| c != '\u{2800}' && c != '\n'));
    }

    #[test]
    fn version_5_draws_the_default_size_and_clamps() {
        let art = run(&["VERSION", "5"]).unwrap();
        let first = art.lines().next().unwrap();
        assert_eq!(first.chars().count(), 66);
        // One column, one square: one character.
        let art = run(&["VERSION", "5", "0", "0", "0"]).unwrap();
        assert_eq!(art.lines().next().unwrap().chars().count(), 1);
    }

    #[test]
    fn version_6_draws_a_skyline_in_colors() {
        let art = run(&["VERSION", "6", "5", "3"]).unwrap();
        let (drawing, footer) = art.split_once("\nDedicated").unwrap();
        assert!(footer.ends_with("by hikikomori. Redis ver. 8.12.0\n"));
        let lines: Vec<&str> = drawing.split('\n').collect();
        assert_eq!(lines.len(), 3);
        for line in lines {
            assert_eq!(line.matches("\x1b[0m").count(), 5);
        }
        assert!(run(&["VERSION", "6", "0", "-5"])
            .unwrap()
            .starts_with("\x1b["));
    }

    #[test]
    fn version_8_writes_a_stanza_of_tape_mark_i() {
        for args in [&[][..], &["VERSION", "8"][..], &["VERSION"][..]] {
            let poem = run(args).unwrap();
            let (stanza, about) = poem.split_once("\n\nIn 1961").unwrap();
            assert!(about.ends_with("original Italian output. Redis ver. 8.12.0\n"));
            assert!(!stanza.contains('/'));
            assert_eq!(stanza, stanza.to_ascii_uppercase());
            let first = stanza.lines().next().unwrap();
            let english: Vec<String> = VERSES
                .iter()
                .map(|v| v.en.to_ascii_uppercase().replace('/', " "))
                .collect();
            assert!(english.iter().any(|v| v == first));
        }
        let poem = run(&["it"]).unwrap();
        let first = poem.lines().next().unwrap();
        assert!(VERSES
            .iter()
            .any(|v| v.it.to_ascii_uppercase().replace('/', " ") == first));
    }

    #[test]
    fn each_verse_of_a_stanza_follows_from_the_one_before() {
        let mut rand = Rand::new();
        for _ in 0..50 {
            let poem = poem(&[], &mut rand);
            let stanza: Vec<&Verse> = poem
                .split("\n\n")
                .next()
                .unwrap()
                .lines()
                .map(|line| {
                    VERSES
                        .iter()
                        .find(|v| v.en.to_ascii_uppercase().replace('/', " ") == line)
                        .unwrap()
                })
                .collect();
            assert!(!stanza.is_empty() && stanza.len() <= STANZA_MAX);
            for pair in stanza.windows(2) {
                assert_ne!(pair[0].group, pair[1].group);
            }
        }
    }
}
