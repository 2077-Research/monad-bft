"""Configure independent fixed-roster Monad devnet validators and initialize native TrieDB."""
import os
from pathlib import Path
import re
import shutil
import subprocess
import tomllib


def command(runtime, name, *args):
    return [str(runtime/"ld-linux-x86-64.so.2"), "--library-path", str(runtime), str(runtime/name), *map(str, args)]


def devnet_env():
    return os.environ | {"MONAD_DEVNET_FORK_TS": str(2**64-1)}


def key(runtime, path, kind):
    # monad-keystore prints private material on stdout. Only retain the public field.
    output = subprocess.check_output(command(runtime, "monad-keystore", "create", "--keystore-path", path,
                                             "--key-type", kind, "--password", ""), text=True)
    pubkey = re.search(r"public key: ([a-fA-F0-9]+)$", output, re.MULTILINE)
    if not pubkey or len(pubkey[1]) != {"secp": 66, "bls": 96}[kind]:
        raise ValueError("unexpected validator public key")
    return "0x" + pubkey[1]


def replace_setting(text, field, value):
    updated, n = re.subn(rf"^{field} = .*", f"{field} = {value}", text, flags=re.MULTILINE)
    if n != 1:
        raise ValueError(f"expected one {field} in stock node.toml")
    return updated


def prepare(tier, endpoints, runtime, template_dir, weights=None):
    if weights is None:
        weights = [1] * len(endpoints)
    tier.mkdir()
    members = []
    for i, endpoint in enumerate(endpoints):
        host, port = endpoint.rsplit(':',1)
        port = int(port)
        node = tier / str(i)
        config = node / "config"
        config.mkdir(parents=True)
        for filename in ("forkpoint.genesis.toml", "profile.json"):
            shutil.copyfile(template_dir / filename, config / filename)
        shutil.copyfile(config / "forkpoint.genesis.toml", config / "forkpoint.toml")
        secp = key(runtime, config / "id-secp", "secp")
        bls = key(runtime, config / "id-bls", "bls")
        signed = subprocess.check_output(command(runtime, "sign-name-record", "--address", endpoint,
                            "--authenticated-udp-port", port + 1, "--self-record-seq-num", 0,
                            "--keystore-path", config / "id-secp", "--password", ""), text=True)
        record = tomllib.loads(signed)
        if record["self_address"] != endpoint or record["self_auth_port"] != port + 1:
            raise ValueError("incorrect signed endpoint")
        members.append((node, host, port, secp, bls, record["self_name_record_sig"]))
    validators = "[[validator_sets]]\nepoch = 1\n" + "".join(
        f'\n[[validator_sets.validators]]\nnode_id = "{secp}"\nstake = {weight}\ncert_pubkey = "{bls}"\n'
        for (_, _, _, secp, bls, _), weight in zip(members, weights, strict=True))
    for node, host, port, secp, _, signature in members:
        peers = "\n".join(
            f'[[bootstrap.peers]]\naddress = "{other_host}:{other_port}"\nauth_port = {other_port + 1}\n'
            f'record_seq_num = 0\nsecp256k1_pubkey = "{other_key}"\nname_record_sig = "{sig}"'
            for _, other_host, other_port, other_key, _, sig in members if other_key != secp)
        template = (template_dir / "node.toml").read_text()
        if template.count("[bootstrap]\npeers = []") != 1:
            raise ValueError("unexpected stock bootstrap layout")
        if peers:
            template = template.replace("[bootstrap]\npeers = []", "[bootstrap]\n" + peers)
        # Use the native socket-buffer knob within the configuration host's UDP limits.
        buffer_size = min(62_500_000, *(int(Path("/proc/sys/net/core", k).read_text())
                                      for k in ("rmem_max", "wmem_max")))
        template = template.replace("[network]\n", f"[network]\nbuffer_size = {buffer_size}\n")
        template += '\n[metrics]\nlisten_addr = "127.0.0.1:0"\n'
        for name, value in {
            "node_name": f'"{tier.name}-{node.name}"', "self_address": f'"{host}:{port}"',
            "self_auth_port": port + 1, "self_name_record_sig": f'"{signature}"',
            "bind_address_host": f'"{host}"', "bind_address_port": port,
            "authenticated_bind_address_port": port + 1,
        }.items():
            template = replace_setting(template, name, value)
        config = node / "config"
        (config / "validators.toml").write_text(validators)
        (config / "node.toml").write_text(template)
        # The pinned client deserializes the complete config and signs its record.
        subprocess.run(command(runtime, "sign-name-record", "write", "--node-config", config / "node.toml",
                               "--keystore-path", config / "id-secp", "--output", config / "self.toml"),
                       check=True, stdout=subprocess.DEVNULL)
    return {m[3] for m in members}


def create_database(path, runtime):
    (path / "ledger").mkdir()
    (path / "ledger/wal").touch()
    db = path / "test.db"
    with db.open("xb") as f:
        f.truncate(4_000_000_000)
    for stage, cmd in [
        ("create", command(runtime, "monad-mpt", "--storage", db, "--create", "--state-machine", "monad",
                           "--root-offsets-chunk-count=2")),
        ("genesis", command(runtime, "monad", "--chain", "monad_devnet", "--db", db,
                            "--block_db", path / "ledger", "--nblocks", 0)),
    ]:
        with (path / f"{stage}.log").open("x") as log:
            subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, env=devnet_env(),
                           timeout=120, check=True)
        print(f"{stage} completed", flush=True)
