import os
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "ForgeOra API"
    version: str = "1.0.0"
    log_level: str = "INFO"
    cors_allow_origins: list[str] = ["*"]
    mongodb_url: str = "mongodb+srv://forgeora:YRiBi7sOUFVTnCYV@forgeora.kjyekti.mongodb.net/forgeora"

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    @property
    def app_version(self) -> str:
        # Backwards-compatible alias for some templates/configs
        return self.version

    # Server

    


settings = Settings()
