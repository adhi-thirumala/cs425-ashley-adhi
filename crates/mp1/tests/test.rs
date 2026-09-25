mod common;

use crate::common::utils::{
  check_client_output, execute_query, extract_counts, get_client_logs, parse_known_toml,
};

#[test]
fn extra_rare_query() {
  let expected_counts = vec![1, 1, 1, 1, 1, 1, 2, 0, 1, 2];

  let client_output = execute_query("20.231.16".to_string());

  let client_counts = extract_counts(&client_output);

  assert_eq!(client_counts, expected_counts);

  let res = check_client_output(
    get_client_logs(&client_output),
    parse_known_toml("extra_rare_lines.toml".to_string()).expect("expected lines toml parses"),
  );

  assert_eq!(res, true);
}

#[test]
fn rare_query() {
  let expected_counts = vec![475, 438, 489, 465, 423, 441, 410, 503, 437, 398];

  let client_counts = extract_counts(&execute_query("grant".to_string()));

  assert_eq!(client_counts, expected_counts);
}

#[test]
fn infrequent_query() {
  let expected_counts = vec![
    36687, 35108, 35117, 35183, 35529, 35263, 35062, 35569, 35071, 34400,
  ];

  let client_counts = extract_counts(&execute_query("cart".to_string()));

  assert_eq!(client_counts, expected_counts);
}

#[test]
fn frequent_query() {
  let expected_counts = vec![
    170372, 160563, 161169, 162590, 162714, 161189, 161050, 164776, 161852, 159130,
  ];

  let client_counts = extract_counts(&execute_query("GET".to_string()));

  assert_eq!(client_counts, expected_counts);
}
