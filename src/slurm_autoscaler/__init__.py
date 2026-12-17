#!/usr/bin/env python3
"""Main module providing Slurm autoscaling functions with Terraform Cloud or GitLab"""
import json
import logging
import sys

from enum import Enum
from os import environ, path
from subprocess import run, PIPE, CalledProcessError
from datetime import datetime, timezone

from filelock import FileLock
from hostlist import expand_hostlist
from requests.exceptions import RequestException

from .gitlab import GitLabClient, GITLAB_TOKEN_PREFIXES
from .tfe import TFEClient

POOL_VAR = environ.get("AUTOSCALER_POOL_VAR", "pool")
LOG_LEVEL = environ.get("AUTOSCALE_TFE_LOG_LEVEL", "INFO")

logging.basicConfig(
    format="%(asctime)s %(levelname)s %(message)s",
    level=LOG_LEVEL,
    datefmt="%Y-%m-%d %H:%M:%S",
)



INSTANCE_TYPES = frozenset(
    [
        "aws_instance",
        "azurerm_linux_virtual_machine",
        "google_compute_instance",
        "openstack_compute_instance_v2",
        "incus_instance",
    ]
)


class AutoscaleException(Exception):
    """Raised when something bad happened in autoscale main"""


class Commands(Enum):
    """Enumerate the name of script's commands"""

    RESUME = "resume"
    RESUME_FAIL = "resume_fail"
    SUSPEND = "suspend"

def scontrol(arg_list):
    """Run Slurm scontrol command and return stdout as a string
    if the command could complete successfully.
    """
    try:
        scontrol_run = run(
            ["scontrol"] + arg_list,
            stdout=PIPE,
            stderr=PIPE,
            check=True,
        )
    except FileNotFoundError as exc:
        raise AutoscaleException("Cannot find command scontrol") from exc
    except CalledProcessError as exc:
        raise AutoscaleException(
            f"Error while calling scontrol: {exc}"
        ) from exc
    return scontrol_run.stdout.decode()

def change_host_state(hostlist, state, reason=None):
    """Change the state of the hostlist in Slurm with scontrol.
    Called when an exception occurred and we have to revert course with
    the state set by Slurm after calling resumeprogram or suspendprogram.
    """
    reason = [f"reason={reason}"] if reason is not None else []
    arg_list = ["update", f"NodeName={hostlist}", f"state={state}"] + reason
    return scontrol(arg_list)

def list_nodes_with_states(states):
    """Return a list of hostnames that present all {states} in their
    state list when listing their attributes with:
      scontrol show node --json <node_name>
    """
    arg_list = ["show", "node", "--json"]
    output = scontrol(arg_list)
    all_nodes = json.loads(output)
    states_nodes = set(
        node["hostname"]
        for node in all_nodes["nodes"]
        if all(state in node["state"] for state in states)
    )
    return states_nodes


def create_maint_resv(hostlist, comment, duration="5:00"):
    """Create a maintenance reservation starting now and lasting {duration}
    on the provided list of nodes.
    """
    arg_list = [
        "create",
        "reservation",
        "StartTime=now",
        "Flags=MAINT",
        f"Nodes={hostlist}",
        f"Duration={duration}",
        "User=root",
        f"Comment={comment}",
    ]
    return scontrol(arg_list)


def suspend_cloud_scaling(hostlist, comment, duration="5:00"):
    """Prevent Slurm from scheduling jobs on the nodes in {hostlist}
    for {duration}.

    If at some point we want to pause scheduling on all cloud nodes
    that are powered down, we would do the following
        nodes = set()
        if hostlist is not None:
        nodes.update(expand_hostlist(hostlist))
        nodes.update(list_nodes_with_states(("POWERED_DOWN", "CLOUD")))
        hostlist = collect_hostlist(nodes)
    """
    # To create a maintenance reservation of {duration}, the nodes
    # need to be not busy, so we change their state to DOWN first
    # so we can create the reservation. Once the reservation is
    # set, we can put them back in IDLE state, so job can be scheduled
    # once the maintenance {duration} is over.
    change_host_state(hostlist, state="DOWN", reason="suspend cloud scaling")
    create_maint_resv(hostlist, comment, duration=duration)
    change_host_state(hostlist, state="IDLE")


def resume(hostlist=sys.argv[-1]):
    """Issue a request to the cloud backend to power up the instances listed
    in hostlist.
    """
    try:
        main(Commands.RESUME, frozenset.union, hostlist)
    except AutoscaleException as exc:
        msg = f"Failed to resume '{hostlist}': {exc}"
        logging.error(msg)
        try:
            change_host_state(hostlist, state="POWER_DOWN_FORCE", reason="failed to resume")
            suspend_cloud_scaling(hostlist, comment=msg)
        except AutoscaleException as cleanup_exc:
            logging.error("Cleanup failed after resume error: %s", cleanup_exc)
        return 1
    return 0


def suspend(hostlist=sys.argv[-1]):
    """Issue a request to the cloud backend to power down the instances listed
    in hostlist.
    """
    try:
        main(Commands.SUSPEND, frozenset.difference, hostlist)
    except AutoscaleException as exc:
        msg = f"Failed to suspend '{hostlist}': {exc}"
        logging.error(msg)
        try:
            suspend_cloud_scaling(hostlist, comment=msg)
        except AutoscaleException as cleanup_exc:
            logging.error("Cleanup failed after suspend error: %s", cleanup_exc)
        return 1
    return 0


def resume_fail(hostlist=sys.argv[-1]):
    """Issue a request to the cloud backend to power down the instances listed
    in hostlist.
    """
    try:
        main(Commands.RESUME_FAIL, frozenset.difference, hostlist)
    except AutoscaleException as exc:
        msg = f"Failed to resume_fail '{hostlist}': {exc}"
        logging.error(msg)
        try:
            suspend_cloud_scaling(hostlist, comment=msg)
        except AutoscaleException as cleanup_exc:
            logging.error("Cleanup failed after resume_fail error: %s", cleanup_exc)
        return 1
    return 0


def create_client():
    """Return the cloud client object configured through the environment.

    Both backends are configured through AUTOSCALER_TOKEN and
    AUTOSCALER_WORKSPACE, the workspace being the Terraform Cloud workspace
    name or the GitLab project id. The backend is picked from the prefix of
    the token.
    """
    for var in ("AUTOSCALER_TOKEN", "AUTOSCALER_WORKSPACE"):
        if var not in environ:
            raise AutoscaleException(
                f"{sys.argv[0]} requires environment variable {var}"
            )

    token = environ["AUTOSCALER_TOKEN"]
    workspace = environ["AUTOSCALER_WORKSPACE"]

    if token.startswith(GITLAB_TOKEN_PREFIXES):
        return GitLabClient(token=token, workspace=workspace)

    return TFEClient(token=token, workspace=workspace)


def get_pool(client):
    """Retrieve id and content of the POOL variable from the cloud backend"""
    try:
        var = client.fetch_variable(POOL_VAR)
    except RequestException as exc:
        raise AutoscaleException(
            f"Connection to the cloud backend failed while fetching the pool variable: {exc}"
        ) from exc
    except (ValueError, KeyError) as exc:
        raise AutoscaleException(
            f"Invalid response while reading pool variable: {exc}"
        ) from exc

    if var is None:
        raise AutoscaleException(
            f'"{POOL_VAR}" variable not found in {client.describe()}'
        )

    if isinstance(var["value"], list):
        return var["id"], frozenset(var["value"])

    # When the pool variable was incorrectly initialized, we avoid a
    # catastrophe by ignoring the value and returning an empty set.
    return var["id"], frozenset()


def get_instances(resources, hosts):
    """Return resource addresses that match hosts list."""
    instances = []
    for resource in resources:
        if (
            resource["attributes"]["provider-type"] in INSTANCE_TYPES
            and resource["attributes"]["name-index"] in hosts
        ):
            instances.append(f"module.{resource['attributes']['address']}")
    return frozenset(instances)


def get_provisioners(resources):
    """Return the provisioner resource address"""
    provisioners = []
    for resource in resources:
        if resource["attributes"]["provider-type"] == "terraform_data":
            address = resource["attributes"]["address"].split(".")
            if len(address) >= 3 and address[1] == "provision":
                address = f"module.{address[0]}.module.{address[1]}.{'.'.join(address[2:])}"
                provisioners.append(address)
    return frozenset(provisioners)


def check_workspace_lock(client, max_run_time=300):
    """Check if the workspace is currently locked by a user or if it has been
    locked by a single run for more than max_run_time. In which case, there is
    little hope of this run executing on time, so we give up.
    """
    try:
        workspace_lock = client.get_workspace_lock()
    except RequestException as exc:
        raise AutoscaleException(
            f"Could not retrieve workspace lock status, giving up scaling. {exc}"
        ) from exc
    except (ValueError, KeyError) as exc:
        raise AutoscaleException(
            f"Invalid response while reading workspace lock status. {exc}"
        ) from exc

    if not workspace_lock.locked:
        return

    if workspace_lock.type != "runs":
        raise AutoscaleException(
            f"{workspace_lock.type} {workspace_lock.id} locked the workspace, cannot scale."
        )

    if (datetime.now(tz=timezone.utc) - workspace_lock.last_update).total_seconds() > max_run_time:
        raise AutoscaleException(
            f"Workspace has been locked for more than "
            f"{max_run_time}s by {workspace_lock.id}, giving up scaling."
        )


def get_slurmctld_state_location():
    """Return the value of StateSaveLocation from Slurm config
    using scontrol show config.
    """
    config_output = scontrol(["show", "config"])
    for line in config_output.split("\n"):
        try:
            lhs, rhs = line.split("=")
        except ValueError:
            continue
        if lhs.strip() == "StateSaveLocation":
            return rhs.strip()
    return "/var/spool"


def main(command, set_op, hostlist):
    """Issue a request to the cloud backend to modify the pool variable using
    the operation provided as set_op and the hostnames provided in hostlist,
    then apply the change.
    """
    hosts = frozenset(expand_hostlist(hostlist))
    client = create_client()
    lock_path = path.join(get_slurmctld_state_location(), "autoscale_tfe_pool.lock")
    with FileLock(lock_path):
        check_workspace_lock(client, max_run_time=300)
        var_id, pool = get_pool(client)
        next_pool = set_op(pool, hosts)
        if pool != next_pool:
            try:
                client.update_variable(var_id, list(next_pool))
            except RequestException as exc:
                raise AutoscaleException(
                    f"Request to the cloud backend failed while updating the pool variable: {exc}"
                ) from exc
        else:
            logging.warning(
                '%s %s: pool variable value is unchanged',
                command.value,
                hostlist,
            )

        try:
            resources = client.fetch_resources()
        except RequestException as exc:
            raise AutoscaleException(
                f"Request to the cloud backend failed while fetching resources: {exc}"
            ) from exc
        except (ValueError, KeyError) as exc:
            raise AutoscaleException(
                f"Invalid response while reading resources: {exc}"
            ) from exc

        try:
            # Target existing instances only when removing nodes from the pool.
            # On resume, Terraform must evaluate the broader module graph so newly
            # requested instances can be created even if some requested instances
            # already exist.
            if command in (Commands.SUSPEND, Commands.RESUME_FAIL):
                instances = get_instances(resources, hosts)
            else:
                instances = frozenset()
            provisioners = get_provisioners(resources)
        except KeyError as exc:
            raise AutoscaleException(
                "Resource response mismatches what's expected."
            ) from exc

        try:
            run_id = client.apply(
                f"Slurm {command.value} {hostlist}".strip(),
                targets=list(instances | provisioners),
                variables=[{"key" : POOL_VAR, "value": json.dumps(list(next_pool))}]
            )
        except RequestException as exc:
            raise AutoscaleException(
                f"Request to the cloud backend failed while submitting the run: {exc}"
            ) from exc
        except (ValueError, KeyError) as exc:
            raise AutoscaleException(
                f"Invalid response while submitting the run: {exc}"
            ) from exc
        logging.info("%s %s (%s)", command.value, hostlist, run_id)

    if command == Commands.RESUME_FAIL:
        change_host_state(hostlist, "IDLE")
