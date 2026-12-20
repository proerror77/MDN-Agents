mod model;

use std::io::{self, BufRead, Read, Write};
use std::path::Path;
use std::thread;

use model::Model;

const MAX_LINE: usize = 64 * 1024;

fn serve(model: &Model) -> io::Result<()> {
    let mut line = Vec::new();
    loop {
        line.clear();
        {
            // Hold stdin only while framing. At most four requests are in flight,
            // and the pipe applies backpressure without an unbounded job queue.
            let mut input = io::stdin().lock();
            let n = input
                .by_ref()
                .take(MAX_LINE as u64 + 1)
                .read_until(b'\n', &mut line)?;
            if n == 0 {
                return Ok(());
            }
            if n > MAX_LINE {
                if !line.ends_with(b"\n") {
                    input.skip_until(b'\n')?;
                }
                line.clear(); // One malformed response for the entire oversized frame.
            }
        }
        let answer = model.answer(&line);
        let mut output = io::stdout().lock();
        writeln!(output, "{answer}")?;
        output.flush()?;
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().collect();
    let [_, directory, release] = args.as_slice() else {
        return Err("usage: mdn-private-inference BUNDLE RELEASE_DIGEST".into());
    };
    let model = Model::open(
        Path::new(directory),
        release.to_str().ok_or("invalid digest")?.to_owned(),
    )?;
    thread::scope(|scope| {
        let workers: Vec<_> = (0..4).map(|_| scope.spawn(|| serve(&model))).collect();
        for worker in workers {
            worker
                .join()
                .map_err(|_| io::Error::other("worker failed"))??;
        }
        Ok::<_, io::Error>(())
    })?;
    Ok(())
}
