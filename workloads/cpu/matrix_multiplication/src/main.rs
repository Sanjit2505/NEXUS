use std::fs;
use std::path::Path;
use std::time::Instant;

fn main() {
    let start = Instant::now();
    let input_path = Path::new("/nexus/input/matrix_a.txt");
    let output_dir = Path::new("/nexus/output");

    let a = if input_path.exists() {
        let content = fs::read_to_string(input_path).unwrap_or_default();
        let nums: Vec<i64> = content
            .split_whitespace()
            .filter_map(|s| s.parse::<i64>().ok())
            .collect();
        if nums.len() >= 4 {
            [[nums[0], nums[1]], [nums[2], nums[3]]]
        } else {
            [[1, 2], [3, 4]]
        }
    } else {
        [[1, 2], [3, 4]]
    };

    let b = [[5, 6], [7, 8]];
    let mut c = [[0i64; 2]; 2];
    for i in 0..2 {
        for j in 0..2 {
            for k in 0..2 {
                c[i][j] += a[i][k] * b[k][j];
            }
        }
    }

    let elapsed = start.elapsed();
    let result_text = format!(
        "Matrix Multiplication Result: {:?}\nExecution Time: {:?}\n",
        c, elapsed
    );
    print!("{}", result_text);

    if output_dir.exists() {
        if let Err(e) = fs::write(output_dir.join("result.txt"), &result_text) {
            eprintln!("Failed to write output file: {}", e);
            std::process::exit(1);
        }
    }
}
