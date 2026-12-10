"""Launch a Dagster job through the webserver GraphQL API and wait for its terminal status.
usage: launch_job.py <job_name>   (webserver: http://127.0.0.1:13001)"""

import json
import sys
import time
import urllib.request

URL = "http://127.0.0.1:13001/graphql"


def gql(query, variables=None):
    req = urllib.request.Request(
        URL, json.dumps({"query": query, "variables": variables or {}}).encode(),
        {"content-type": "application/json"},
    )
    return json.load(urllib.request.urlopen(req))["data"]


job = sys.argv[1]
launch = gql(
    "mutation($p: ExecutionParams!){launchRun(executionParams:$p){__typename ... on LaunchRunSuccess{run{runId}} ... on PythonError{message} ... on InvalidSubsetError{message}}}",
    {"p": {"selector": {"repositoryLocationName": "tohaku_lake", "repositoryName": "__repository__", "jobName": job}}},
)["launchRun"]
print(launch, flush=True)
run_id = launch["run"]["runId"]
t0 = time.time()
while True:
    run = gql("query($r:ID!){runOrError(runId:$r){... on Run{status startTime endTime}}}", {"r": run_id})["runOrError"]
    if run["status"] in ("SUCCESS", "FAILURE", "CANCELED"):
        print(run_id, run["status"], f"duration={run['endTime'] - run['startTime']:.1f}s (wall {time.time() - t0:.0f}s)")
        sys.exit(0 if run["status"] == "SUCCESS" else 1)
    time.sleep(5)
