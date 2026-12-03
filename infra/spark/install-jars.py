"""Install JVM dependencies at build time so Spark can run offline."""
import hashlib
import shutil
from pathlib import Path
from urllib.request import urlopen

jars = Path("/opt/spark/jars")
assert (jars / "hadoop-client-runtime-3.3.4.jar").is_file()
assert (jars / "antlr4-runtime-4.9.3.jar").is_file()
for group, artifact, version in [
    ("io.delta", "delta-spark_2.12", "3.3.2"),
    ("io.delta", "delta-storage", "3.3.2"),
    ("org.apache.hadoop", "hadoop-aws", "3.3.4"),
    ("com.amazonaws", "aws-java-sdk-bundle", "1.12.262"),
]:
    name = f"{artifact}-{version}.jar"
    url = f"https://repo.maven.apache.org/maven2/{group.replace('.', '/')}/{artifact}/{version}/{name}"
    with urlopen(url + ".sha1", timeout=60) as response:
        expected = response.read().decode().strip()
    with urlopen(url, timeout=120) as response, (jars / name).open("wb") as target:
        shutil.copyfileobj(response, target)
    digest = hashlib.sha1()
    with (jars / name).open("rb") as downloaded:
        for block in iter(lambda: downloaded.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != expected:
        raise ValueError(f"Checksum mismatch for {name}")
