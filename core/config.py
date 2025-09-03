from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    VALID_CHANNEL_IDS: set[str] = {
        "1401774956404277378", "1401775012083404931",
        "1401775061706346536", "1401775125765947442",
        "1401775181025775738", "1404759535293431849",
        "1404759584450678865"
    }
    DISCORD_GUILD_ID_SUBSCRIPTIONS: dict[str, dict] = {
        "1385491616013221990": {
            "typing": True, "threads": True, "activities": True,
            "members": [], "member_updates": False, "channels": {},
            "thread_member_lists": []
        }
    }
    JOB_ID_FIELD_NAME_PREFIX: str = "Job ID"

settings = Settings()