"""Launch a Dagster job through the webserver GraphQL API and wait for its terminal status.
usage: launch_job.py <job_name> [port]   (webserver: http://127.0.0.1:<port>, default 3110)"""

import json
import sys
import time
import urllib.request

URL = f"http://127.0.0.1:{sys.argv[2] if len(sys.argv) > 2 else 3110}/graphql"


def gql(query, variables=None):
    req = urllib.request.Request(
        URL, json.dumps({"query": query, "variables": variables or {}}).encode(),
        {"content-type": "application/json"},
    )
    return json.load(urllib.request.urlopen(req))["data"]


job = sys.argv[1]
repo = gql("{repositoriesOrError{... on RepositoryConnection{nodes{name location{name}}}}}")["repositoriesOrError"]["nodes"][0]
launch = gql(
    "mutation($p: ExecutionParams!){launchRun(executionParams:$p){__typename ... on LaunchRunSuccess{run{runId}} ... on PythonError{message} ... on InvalidSubsetError{message}}}",
    {"p": {"selector": {"repositoryLocationName": repo["location"]["name"], "repositoryName": repo["name"], "jobName": job}}},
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
