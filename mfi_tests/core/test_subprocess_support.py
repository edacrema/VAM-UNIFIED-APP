import os
import subprocess

from subprocess_support import python_child


def test_fault_kill_targets_the_actual_python_process():
    arguments, environment = python_child(
        ["-c", "import os,time; print(os.getpid(),flush=True); time.sleep(30)"], os.environ
    )
    process = subprocess.Popen(arguments, env=environment, stdout=subprocess.PIPE, text=True)
    try:
        assert int(process.stdout.readline()) == process.pid
        process.kill()
        assert process.wait(10) != 0
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(10)
