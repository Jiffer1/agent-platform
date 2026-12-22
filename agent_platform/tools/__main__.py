"""Run the default tool batch without Redis, PostgreSQL or model credentials."""
from agent_platform.tools import ToolCall, ToolExecutor, create_default_registry


if __name__ == "__main__":
    executor = ToolExecutor(create_default_registry())
    for result in executor.execute_batch_sync([
        ToolCall(id="first", name="add", arguments={"a": 2, "b": 3}),
        ToolCall(id="second", name="add", arguments={"a": 10, "b": 20}),
    ]):
        print(result.model_dump_json())
