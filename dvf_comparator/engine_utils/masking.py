"""
Masking sensitive data
"""
import re


def mask_password_args(args_list):
    """
    Mask passwords
    """
    masked = []
    for arg in args_list:
        if re.search(r"password=", arg, re.IGNORECASE):
            key = arg.split("=")[0]
            masked.append(f"{key}=****")
        else:
            masked.append(arg)
    return masked


def mask_sensitive_data(config):
    """
    Mask sensitive data
    """
    if isinstance(config, dict):
        return {
            k: ("***" if "password" in k.lower() else mask_sensitive_data(v))
            for k, v in config.items()
        }
    if isinstance(config, list):
        return [mask_sensitive_data(item) for item in config]
    return config
