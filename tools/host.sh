#!/usr/bin/env bash
# The AWS host from the laptop (week 3 plan, WP-12): make host-status, host-shell, host-forward.
#
#   tools/host.sh status             the instance, the agent, the deployed release, the services
#   tools/host.sh shell              a shell on the host through Session Manager
#   tools/host.sh forward [port]     forward a port of the host to 127.0.0.1 of the laptop:
#                                    8080 is the API server of Airflow (the default), 3000 Metabase
#   tools/host.sh deploy-log         the status and the output of the newest deployment
#   tools/host.sh start | stop       start or stop the instance by hand, and wait for the state
#   tools/host.sh bi-up | bi-down    start Metabase with the dashboards and their check, or stop
#                                    Metabase (compose/host/bi-up and bi-down of the release)
#   tools/host.sh drill <phase> <first day> <last day>
#                                    one phase of drill DR1 for a range of days, with the
#                                    script of the deployed release (drills/dr1_backfill.py)
#
# The host has no inbound rule and no key pair: Session Manager is the only way in (exit-gate
# row 4). The commands use the profile gbmi of "aws login" (infra/terraform/README.md). The
# commands shell and forward need the Session Manager plugin of the AWS CLI.
set -euo pipefail

export AWS_PROFILE="${AWS_PROFILE:-gbmi}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"

instance() {
  local id
  id="$(aws ec2 describe-instances \
    --filters "Name=tag:Name,Values=gbmi-prod-host" \
              "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query 'Reservations[].Instances[].InstanceId' --output text)"
  if [ -z "$id" ] || [ "$(printf '%s' "$id" | wc -w | tr -d ' ')" != "1" ]; then
    echo "expected one instance with the tag Name=gbmi-prod-host, found: ${id:-none}" >&2
    exit 1
  fi
  printf '%s' "$id"
}

on_host() {
  # Runs fixed commands on the host and prints their output. Nothing here reads a secret.
  local id="$1" command status attempt
  command="$(aws ssm send-command --document-name AWS-RunShellScript --instance-ids "$id" \
    --parameters commands="$2" --query Command.CommandId --output text)"
  status="Pending"
  for attempt in $(seq 1 30); do
    status="$(aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
      --query Status --output text 2> /dev/null || echo Pending)"
    case "$status" in
      Pending | InProgress | Delayed) sleep 2 ;;
      *) break ;;
    esac
  done
  aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
    --query StandardOutputContent --output text
  [ "$status" = "Success" ] || echo "the command on the host ended with: $status"
}

# Systems Manager shows the output of a command only after the command has ended, and keeps
# the first 24,000 characters. A long command therefore gets a time limit, the status is asked
# every 15 seconds, and a result which may be long goes to a file on the host.
POLL_SECONDS="${GBMI_HOST_POLL_SECONDS:-15}"
# The seconds within which the host has to take a long command: later the command does not
# start any more.
DELIVERY_SECONDS=300
# The questions for the status which may fail in a row before the wait ends.
UNREAD_LIMIT=20
# The exit code of the last long command on the host, when Systems Manager gave one.
HOST_EXIT=""
# The lock of drill DR1 on the host: one phase runs at a time.
DRILL_LOCK="/run/gbmi-dr1.lock"

json_list() {
  # The arguments as one JSON list of texts: the form of the parameter "commands".
  python3 -c 'import json, sys; print(json.dumps(sys.argv[1:]))' "$@"
}

on_host_long() {
  # $1: the instance; $2: the time limit in seconds; $3: the commands as a JSON list.
  # Prints the output and the error output of the command. Returns 0 when the command
  # succeeded, 1 when the command ended in another way, and 3 when the command was not sent
  # or its end could not be read: the function then shows no output of the host.
  local id="$1" limit="$2" command="" status waited=0 unread=0 longest
  HOST_EXIT=""
  # The function also runs where a failed command does not end the script, so each call of
  # the AWS CLI is checked here.
  if ! command="$(aws ssm send-command --document-name AWS-RunShellScript --instance-ids "$id" \
    --timeout-seconds "$DELIVERY_SECONDS" \
    --parameters "{\"commands\":$3,\"executionTimeout\":[\"$limit\"]}" \
    --query Command.CommandId --output text)" || [ -z "$command" ] || [ "$command" = "None" ]; then
    echo "the command was not sent to the host: the AWS CLI names the reason above" >&2
    return 3
  fi
  echo "The command $command runs on the host, with a limit of $limit seconds." >&2
  # The host takes the command within the delivery time and ends the command at its limit: a
  # wait which lasts longer than both has lost the command.
  longest=$((DELIVERY_SECONDS + limit + 120))
  while true; do
    if status="$(aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
      --query Status --output text 2> /dev/null)"; then
      unread=0
    else
      # Systems Manager does not know a new command in its first seconds. A question which
      # keeps failing has another cause: the sign-in has ended, or the network is away.
      status="Pending"
      unread=$((unread + 1))
    fi
    case "$status" in
      Pending | InProgress | Delayed) ;;
      *) break ;;
    esac
    if [ "$unread" -ge "$UNREAD_LIMIT" ]; then
      echo "the status of the command $command could not be read $unread times in a row: the sign-in may have ended. The command may still run on the host; its status after a new sign-in: aws ssm get-command-invocation --command-id $command --instance-id $id --query Status" >&2
      return 3
    fi
    if [ "$waited" -ge "$longest" ]; then
      echo "the command $command still has the status $status after $waited seconds, longer than its limit of $limit seconds: read make host-status" >&2
      return 3
    fi
    sleep "$POLL_SECONDS"
    waited=$((waited + POLL_SECONDS))
  done
  HOST_EXIT="$(aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
    --query ResponseCode --output text 2> /dev/null || true)"
  aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
    --query StandardOutputContent --output text || true
  aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
    --query StandardErrorContent --output text >&2 || true
  if [ "$status" != "Success" ]; then
    echo "the command on the host ended with: $status" >&2
    return 1
  fi
}

# The folder of the release which the host runs, as the host reads the folder itself.
RELEASE='/opt/gbmi/releases/$(tr -d "[:space:]" < /opt/gbmi/DEPLOYED)'

case "${1:-}" in
  bi-up)
    # Metabase needs some minutes for its first start on the host; the provisioning and the
    # check follow in the same command.
    id="$(instance)"
    on_host_long "$id" 1800 "$(json_list "$RELEASE/compose/host/bi-up")" || exit 1
    ;;
  bi-down)
    id="$(instance)"
    on_host_long "$id" 600 "$(json_list "$RELEASE/compose/host/bi-down")" || exit 1
    ;;
  drill)
    phase="${2:-}"
    first="${3:-}"
    last="${4:-}"
    case "$phase" in
      enqueue | drain | silver | marts | rebuild | assert) ;;
      *)
        echo "usage: tools/host.sh drill <enqueue|drain|silver|marts|rebuild|assert> <first day> <last day>" >&2
        exit 2
        ;;
    esac
    day='^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
    if ! [[ "$first" =~ $day && "$last" =~ $day ]]; then
      echo "a day is written YYYY-MM-DD: tools/host.sh drill $phase 2026-10-26 2026-11-26" >&2
      exit 2
    fi
    id="$(instance)"
    summary="/tmp/gbmi-dr1-$phase.json"
    progress="/tmp/gbmi-dr1-$phase.log"
    # The script of the release runs with the Python 3.12 of the host, outside any container,
    # and calls the commands of the stack through docker exec. A phase has two hours; a phase
    # which is cut continues when the phase is started again. The lock keeps a second phase
    # away while one runs: two phases at a time would start the runs of each other twice. A
    # phase which finds the lock taken ends with the exit code 75 and writes no file.
    code=0
    on_host_long "$id" 7200 "$(json_list \
      "cd $RELEASE" \
      "exec 8> $DRILL_LOCK" \
      "flock --nonblock 8 || { echo 'a phase of drill DR1 runs on the host already' >&2; exit 75; }" \
      "python3.12 drills/dr1_backfill.py $phase --from $first --to $last > $summary 2> $progress; code=\$?" \
      "tail -n 40 $progress" \
      "echo \"exit code of the phase: \$code\"" \
      "exit \$code")" || code=$?
    if [ "$code" -eq 3 ]; then
      exit 1
    fi
    if [ "$HOST_EXIT" = "75" ]; then
      echo "A phase of drill DR1 runs on the host already: wait for its end, then start the phase again." >&2
      exit 75
    fi
    # The summary of the phase, read with a second short command.
    on_host "$id" "$(json_list "cat $summary")"
    exit "$code"
    ;;
  status)
    id="$(instance)"
    aws ec2 describe-instances --instance-ids "$id" --output table \
      --query 'Reservations[0].Instances[0].{State:State.Name,Type:InstanceType,Market:InstanceLifecycle,Zone:Placement.AvailabilityZone,Launched:LaunchTime}'
    state="$(aws ec2 describe-instances --instance-ids "$id" \
      --query 'Reservations[0].Instances[0].State.Name' --output text)"
    if [ "$state" != "running" ]; then
      echo "The host is $state: the schedule stops the host at 08:00 UTC and starts it at 16:00 UTC."
      exit 0
    fi
    aws ssm describe-instance-information --filters "Key=InstanceIds,Values=$id" --output table \
      --query 'InstanceInformationList[0].{Agent:PingStatus,LastPing:LastPingDateTime,AgentVersion:AgentVersion}'
    on_host "$id" '["echo deployed: $(cat /opt/gbmi/DEPLOYED 2>/dev/null || echo none)","echo previous: $(cat /opt/gbmi/PREVIOUS 2>/dev/null || echo none)","docker ps --format \"{{.Names}} {{.Status}}\" | sort","uptime","df -h / | tail -1","free -m | sed -n 2p"]'
    ;;
  shell)
    aws ssm start-session --target "$(instance)"
    ;;
  forward)
    port="${2:-8080}"
    local_port="${LOCAL_PORT:-1$port}"
    echo "Forwarding the port $port of the host to http://127.0.0.1:$local_port (Ctrl-C ends the session)."
    aws ssm start-session --target "$(instance)" \
      --document-name AWS-StartPortForwardingSession \
      --parameters "{\"portNumber\":[\"$port\"],\"localPortNumber\":[\"$local_port\"]}"
    ;;
  deploy-log)
    # Systems Manager keeps the first 24,000 characters of the output of a command. The host
    # scripts print the steps of a deployment and no value of a secret.
    id="$(instance)"
    # The answer of list-commands comes in pages, and Systems Manager filters after it has cut
    # the pages: a page can hold no deployment, and the output then has an empty line or the
    # word None for the page. The first identifier of the whole answer is the newest
    # deployment.
    command="$(aws ssm list-commands --filters "key=DocumentName,value=gbmi-prod-deploy" \
      --query 'Commands[].CommandId' --output text \
      | tr '\t' '\n' \
      | awk 'length($0) == 36 && $0 ~ /^[0-9a-f-]+$/ && !found { print; found = 1 }')"
    if [ -z "$command" ]; then
      echo "no deployment was sent to the host yet"
      exit 0
    fi
    aws ssm get-command-invocation --command-id "$command" --instance-id "$id" --output table \
      --query '{Status:Status,Started:ExecutionStartDateTime,Ended:ExecutionEndDateTime,ExitCode:ResponseCode}'
    aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
      --query StandardOutputContent --output text
    aws ssm get-command-invocation --command-id "$command" --instance-id "$id" \
      --query StandardErrorContent --output text
    ;;
  start)
    # A start by hand: after a morning without spot capacity, or after a stop by hand. The
    # unit gbmi-stack.service then starts the deployed release.
    id="$(instance)"
    # A spot instance cannot start in the first minute after a stop: AWS first moves its spot
    # request to the status "instance-stopped-by-user", and a start before that is refused
    # with IncorrectSpotRequestState (seen on 2026-11-28). An instance without a spot request
    # answers "None". After two and a half minutes the start is tried anyway, so that AWS
    # names the reason: an instance which AWS stopped for lack of capacity is started by AWS.
    for attempt in $(seq 1 30); do
      request="$(aws ec2 describe-spot-instance-requests --filters "Name=instance-id,Values=$id" \
        --query 'SpotInstanceRequests[0].Status.Code' --output text 2> /dev/null || echo None)"
      case "$request" in
        None | fulfilled | instance-stopped-by-user) break ;;
      esac
      [ "$attempt" -eq 1 ] && echo "Waiting until the spot request of the host allows a start (status: $request)."
      sleep 5
    done
    aws ec2 start-instances --instance-ids "$id" \
      --query 'StartingInstances[0].CurrentState.Name' --output text
    aws ec2 wait instance-running --instance-ids "$id"
    echo "The host is running. Give the stack a few minutes; make host-status shows the services."
    ;;
  stop)
    id="$(instance)"
    aws ec2 stop-instances --instance-ids "$id" \
      --query 'StoppingInstances[0].CurrentState.Name' --output text
    aws ec2 wait instance-stopped --instance-ids "$id"
    echo "The host is stopped. The schedule starts the host at 16:00 UTC; make host-start starts it now."
    ;;
  *)
    echo "usage: tools/host.sh status | shell | forward [port] | deploy-log | start | stop | bi-up | bi-down | drill <phase> <first day> <last day>" >&2
    exit 2
    ;;
esac
