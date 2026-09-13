// getting my reps in

use std::path::Path;
use std::process::{Command, Stdio};


pub fn execute_query(query: String) -> String {
    let mp1 = Path::new(env!("CARGO_MANIFEST_DIR"));

    // populate VMs with logs
    // We can use the logs provided to us and not generate them
    // https://piazza.com/class/mswcsieiaip5ju/post/130
    let generate_output = Command::new("bash")
        .arg("../../scripts/add_logs.sh")
        .current_dir(mp1.join("logs"))
        .stdout(Stdio::null())
        .stdin(Stdio::null())
        .status()
        .expect("Failed add logs to machine");

    eprintln!("hello");

    if generate_output.success() {
        println!("Added logs at all 10 VMs");
    } else {
        eprintln!("Failed to add logs at all 10 VMs");
    }    
    
    // start servers
    let server_output = Command::new("bash")
        .arg("deploy_mp.sh")
        .current_dir(mp1.join("../scripts"))
        .stdout(Stdio::null())
        .stdin(Stdio::null())
        .status()
        .expect("Failed to deploy MP");

    if server_output.success() {
        println!("Deployed MP");
    } else {
        eprintln!("Failed to deploy MP")
    }

    // make query
    let client_output = Command::new("bash")
        .arg("run_client.sh")
        .arg("1")
        .arg(query)
        .current_dir(mp1.join("../scripts"))
        .output()
        .expect("Failed to run client");

    if client_output.status.success() {
        println!("Ran client");
    } else {
        eprintln!("Failed to run client");
    }
    
    String::from_utf8_lossy(&client_output.stdout).to_string()
}

pub fn extract_counts(client_stdout: String) -> Vec<i32> {
    let client_summary = client_stdout  
        .lines()
        .rev()
        .skip(1)
        .take(10)
        .map(|line| {
            let (file, count) = line.split_once(".log: ").expect("Failed to split filename and count");
            let machine = match file.strip_prefix("machine.") {
                Some(m) => match m.parse::<i32>() {
                    Ok(m) => m,
                    Err(_) => -1,
                },
                None => -1,
            };
            let count = match count.trim().parse::<i32>() {
                Ok(c) => c,
                Err(_) => -1,
            }; 
            (machine, count)
        })
        .collect::<Vec<_>>();

    let mut counts = vec![0; 10];
    for (machine, count) in client_summary {
        if 1 <= machine && machine <= 10  {
            counts[(machine - 1) as usize] = count;
        }
    }

    counts
}
