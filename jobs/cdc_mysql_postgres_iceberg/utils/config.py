import logging
LOGGER = logging.getLogger(__name__)

def get_application_properties(properties_dir: str) -> list:
    import json
    import os
    """Read application properties file and return the raw property groups array."""
    if not os.path.isfile(properties_dir):
        raise FileNotFoundError(
            f"A file at '{properties_dir}' was not found"
        )

    try:
        LOGGER.info(f"Loading application properties from: {properties_dir}")
        with open(properties_dir, "r") as file:
            contents = file.read()
            properties = json.loads(contents)
    except json.JSONDecodeError as e:
        LOGGER.error(f"Invalid JSON in properties file: {properties_dir}")
        raise ValueError("Failed to parse properties file") from e

    return properties



def property_map(props: dict, property_group_id: str) -> str:
    """"Extract PropertyMap for a specific property group id from the properties array.
        args:
            props (list): list of property groups (dicts with keys "PropertyGroupId" and "PropertyMap").
            property_group_id (str): the id of the property group to extract.
        returns:
            dict: the PropertyMap for the specified property group id, or an empty dict if not found.
    """
    for prop in props:
        if prop["PropertyGroupId"] == property_group_id:
            return prop["PropertyMap"]
    LOGGER.warning(f"Property group id '{property_group_id}' not found in properties.")
    return {}


def get_secret_manager(secret_name: str, region_name: str = "us-west-2") -> dict:
    """
    Retrieve a secret from AWS Secrets Manager.
    args:
        secret_name (str): The name of the secret to retrieve.
        region_name (str): The AWS region where the secret is stored. Default is "us-west-2".
    returns:
        dict: The secret value as a dictionary.
    """
    import json
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError

    # Create a Secrets Manager client
    session = boto3.session.Session()
    client = session.client(
        service_name='secretsmanager',
        region_name=region_name
    )

    try:
        get_secret_value_response = client.get_secret_value(
            SecretId=secret_name
        )
    except ClientError as e:
        raise e
    except BotoCoreError as e:
        raise e

    secret_raw = get_secret_value_response["SecretString"]
    try:
        secret_dict = json.loads(secret_raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"Secret {secret_name} is not a valid JSON object") from e

    if not isinstance(secret_dict, dict):
        raise ValueError(f"Secret {secret_name} must be a JSON object")

    return secret_dict


def get_secret(key: str, env: dict, **kwargs) -> str:
    """
    Resolve a value from environment variables (local) or Secrets Manager (AWS).
    args:
        key (str): The key to look up in the environment or secret.
        env (dict): A dictionary containing environment variables, including 'ENV'.
        **kwargs: Additional keyword arguments, such as 'region_name' for AWS Secrets Manager.

    - Local (ENV=dev): reads only environment variables.
    - AWS (ENV absent): reads only from secret_dict.
    """
    import os
    if env == 'dev':
        env_value = os.environ.get(key.upper())
        if env_value not in (None, ""):
            return env_value
        raise ValueError(f"Required local variable not found: {key.upper()}")

    secret_dict = get_secret_manager(
        secret_name=f"flink/{env}",
        region_name=kwargs.get("region_name", "us-west-2"),
    )    

    secret_value = secret_dict.get(key)
    if secret_value not in (None, ""):
        return str(secret_value)

    raise ValueError(f"Required secret key not found: {key}")
