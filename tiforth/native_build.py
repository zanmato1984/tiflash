"""Pinned TiFlash native support and compile-command handling."""
import shlex
import subprocess


TIFLASH = "1e98c8ec6627674d848132a8f81b79baec80a7ad"
TRACKER_SOURCE = "dbms/src/Common/MemoryTracker.cpp"
# The four DBMS support objects explicitly added to gtests_dbms at the pin.
SUPPORT = ("/StorageConfigParser.cpp.o", "/UserConfigParser.cpp.o",
           "/RaftConfigParser.cpp.o", "/AggregateFunctionSum.cpp.o")


def compile_unit(rows, unit, source, dest, stage, native, extra_flags=()):
    row = next(r for r in rows if r["file"].endswith(unit))
    command = shlex.split(row["command"])
    # The bundled Poco headers used by the adapters are system headers.
    for index, arg in enumerate(command):
        if arg.startswith("-I") and "/contrib/poco/" in arg:
            command[index] = "-isystem" + arg[2:]
    command[command.index("-c") + 1] = str(source)
    command[command.index("-o") + 1] = str(dest)
    command[1:1] = ["-I" + str(stage / "dbms/src"), "-I" + str(native)]
    command.extend(extra_flags)
    subprocess.run(command, cwd=row["directory"], check=True)
