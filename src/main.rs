mod rinx;

use std::time::Duration;

use rinx::RinX;

fn main() {
    let worker_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    let mut rinx = RinX::new("0.0.0.0:8081", Duration::from_millis(500), worker_count)
        .expect("failed to initialize RinX");

    rinx.run();
}
