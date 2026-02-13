use http::StatusCode;

use crate::common;

#[tokio::test]
async fn check_metrics_name() {
	let ctx = common::context();

	let req_url = format!("{}metrics", ctx.garage.admin_uri());
	let response = ctx
		.reqwest
		.get(req_url)
		//.bearer_auth(token)
		.send()
		.await
		.expect("metrics uri request failed");

	assert_eq!(response.status(), StatusCode::OK);
	let body = response
		.text()
		.await
		.expect("extract metrics result failed");

	//dbg!(&body);
	let invalid_metrics_name = body
		.lines()
		.filter(isnot_comment_line) // skip the comment lines
		.filter(hasnt_prefix_garage)
		.collect::<Vec<_>>();

	if !invalid_metrics_name.is_empty() {
		panic!("metrics name should all start with 'garage_' prefix.\nDoc: https://prometheus.io/docs/practices/naming/#metric-names\n\nInvalid:\n{:#?}", invalid_metrics_name);
	}
}

fn isnot_comment_line(line: &&str) -> bool {
	!line.starts_with("#")
}

fn hasnt_prefix_garage(line: &&str) -> bool {
	!line.starts_with("garage_")
}
