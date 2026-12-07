#!/usr/bin/env python3
"""Powers our VMs on (or off) through the CS vSphere REST API, the same calls cs-vmfarm-poweron
makes, but for every VM at once and asking for the password only once.

Run it on the ews host (vc.cs.illinois.edu is reachable from there):
    scp scripts/vm_power.py ews:~ && ssh -t ews python3 vm_power.py on      # or: off
    ssh -t ews python3 vm_power.py on 3 7                                    # only VMs 3 and 7
"""

import base64
import getpass
import json
import sys
import urllib.request

VSPHERE = "https://vc.cs.illinois.edu"
VM_NAME = "fa26-cs425-c{:03d}.cs.illinois.edu"


def call(method, path, session=None, auth=None):
    req = urllib.request.Request(VSPHERE + path, method=method)
    if session:
        req.add_header("vmware-api-session-id", session)
    if auth:
        req.add_header("Authorization", "Basic " + base64.b64encode(auth.encode()).decode())
    with urllib.request.urlopen(req) as resp:
        body = resp.read()
    return json.loads(body) if body else None


def main():
    if len(sys.argv) < 2 or sys.argv[1] not in ("on", "off"):
        sys.exit(__doc__)
    action = "start" if sys.argv[1] == "on" else "stop"
    vms = [int(v) for v in sys.argv[2:]] or range(1, 11)

    user = input("NetID: ")
    password = getpass.getpass("Password: ")
    session = call("POST", "/rest/com/vmware/cis/session", auth=f"{user}:{password}")["value"]
    try:
        for n in vms:
            name = VM_NAME.format(n)
            found = call("GET", f"/rest/vcenter/vm?filter.names={name}", session)["value"]
            if not found:
                print(f"{name}: not found (check the name and your permissions)")
                continue
            try:
                call("POST", f"/rest/vcenter/vm/{found[0]['vm']}/power/{action}", session)
                print(f"{name}: powered {sys.argv[1]}")
            except urllib.error.HTTPError as e:
                # vSphere refuses to start a running VM (or stop a stopped one)
                print(f"{name}: not changed ({e.code}; probably already {sys.argv[1]})")
    finally:
        call("DELETE", "/rest/com/vmware/cis/session", session)


if __name__ == "__main__":
    main()
