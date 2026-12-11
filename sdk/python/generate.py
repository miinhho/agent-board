import sys
import sysconfig
from pathlib import Path

import grpc_tools
from grpc_tools import protoc


def main() -> int:
    sdk = Path(__file__).resolve().parent
    api = sdk.parents[1] / "api"
    bundled_protos = Path(grpc_tools.__file__).parent / "_proto"
    scripts = Path(sysconfig.get_path("scripts"))
    suffix = ".exe" if sys.platform == "win32" else ""
    output = (sdk / "src").as_posix()

    # Protoc derives Python import paths from the virtual source path, but
    # keeps the proto package declarations and gRPC method names unchanged.
    return protoc.main(
        [
            "protoc",
            f"-Iagent_board={api.as_posix()}",
            f"-I{bundled_protos.as_posix()}",
            f"--python_out={output}",
            f"--grpc_python_out={output}",
            f"--plugin=protoc-gen-mypy={(scripts / ('protoc-gen-mypy' + suffix)).as_posix()}",
            f"--plugin=protoc-gen-mypy_grpc={(scripts / ('protoc-gen-mypy_grpc' + suffix)).as_posix()}",
            f"--mypy_out={output}",
            f"--mypy_grpc_out={output}",
            *(
                f"agent_board/{name}/v1/{name}.proto"
                for name in (
                    "access",
                    "execution",
                    "gateway",
                    "inbox",
                    "workspace",
                )
            ),
            "agent_board/execution/v1/workload_assignment.proto",
            "agent_board/workspace/v1/create_policy.proto",
        ]
    )


if __name__ == "__main__":
    raise SystemExit(main())
