import evolution

def test_bot_evolution_import_contract():
    required = ("init_evolution", "active_config", "record_features", "run_evolution")
    for name in required:
        assert callable(getattr(evolution, name, None)), name

