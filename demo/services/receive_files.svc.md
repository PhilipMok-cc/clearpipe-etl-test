# loading files

Files are sent to `data/in/`, then find the format file based on the filename, check, and load.

~~~~toml service
id = "receive_files"
pipe = "pipelines/receive_files.pipe.md"
from = "file"
folder = "data/in"
formats = "formats/received"
~~~~
