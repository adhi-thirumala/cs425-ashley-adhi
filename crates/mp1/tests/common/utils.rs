// getting my reps in

use std::fs;
use std::path::Path;
use std::process::{Command, Stdio};

use serde::Deserialize;

#[derive(Deserialize, Debug)]
struct KnownLines {
  lines: Vec<Vec<String>>,
}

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

pub fn extract_counts(client_stdout: &String) -> Vec<i32> {
  let client_summary = client_stdout
    .lines()
    .rev()
    .skip(2)
    .take(10)
    .map(|line| {
      eprintln!("line: {}", line);
      let (file, count) = line
        .split_once(".log: ")
        .expect("Failed to split filename and count");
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
    if 1 <= machine && machine <= 10 {
      counts[(machine - 1) as usize] = count;
    }
  }

  counts
}

pub fn parse_known_toml(file_path: String) -> Result<Vec<Vec<String>>, anyhow::Error> {
  let content = fs::read_to_string(
    Path::new(env!("CARGO_MANIFEST_DIR"))
      .join("tests")
      .join(file_path),
  )?;

  let known: KnownLines = toml::from_str(&content)?;

  Ok(known.lines)
}

// this is the worst thing in the whole wide world
pub fn get_client_logs(client_output: &String) -> Vec<Vec<String>> {
  if let Some((logs, _summary)) = client_output.split_once("Summary:\n") {
    let mut thing = logs
      .to_string()
      .split("machine.")
      .filter(|chunk| !chunk.is_empty())
      .collect::<Vec<_>>()
      .into_iter()
      .map(|chunk| {
        let (machine_number, rest) = match chunk.split_once(".log: ") {
          Some((num, r)) => (
            num.parse::<i32>().expect("machine number should parse"),
            r.lines().skip(1).map(|l| l.to_string()).collect::<Vec<_>>(),
          ),
          None => {
            eprintln!("hey there is nothing here!!");
            (0, Vec::new())
          }
        };

        (machine_number, rest)
      })
      .collect::<Vec<_>>();

    thing.sort_by(|a, b| a.0.cmp(&b.0));

    thing.into_iter().map(|tup| tup.1).collect::<Vec<_>>()
  } else {
    eprintln!("could not split on summary");
    Vec::new()
  }
}

pub fn check_client_output(client_logs: Vec<Vec<String>>, known_lines: Vec<Vec<String>>) -> bool {
  for (machine, lines) in known_lines.into_iter().enumerate() {
    if client_logs[machine] != lines {
      eprintln!("not found, client: {:?}", client_logs[machine]);
      eprintln!("not found, expected: {:?}\n", lines);
      return false;
    }
  }

  true
}
