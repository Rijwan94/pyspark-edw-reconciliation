from pathlib import Path

from src.generate_sample_data import generate


def test_generate_sample_data_creates_csv_with_dq_cases(tmp_path, monkeypatch):
    import src.generate_sample_data as mod

    monkeypatch.setattr(mod, "OUT_DIR", tmp_path)
    csv_path = generate(rows=120, seed=7)
    assert Path(csv_path).exists()
    lines = Path(csv_path).read_text(encoding="utf-8").splitlines()
    # 1 header + 120 base rows + 10 injected duplicates = 131
    assert len(lines) == 131
