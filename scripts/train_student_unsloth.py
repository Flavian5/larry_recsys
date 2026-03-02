#!/usr/bin/env python
"""
Fine-tune student model with Unsloth on GCP VM.

Supports 4-bit quantization for T4 GPU, exports to GGUF for Ollama.

Usage:
    # On GCP VM with GPU
    pip install unsloth "trl<0.9.0" datasets
    
    PYTHONPATH=src python scripts/train_student_unsloth.py \
        --training-data data/training/student/train.jsonl \
        --validation-data data/training/student/validation.jsonl \
        --output-dir /tmp/rpg_student \
        --model unsloth/Qwen2.5-7B-Instruct-bnb-4bit \
        --max-steps 60
"""

from __future__ import annotations

import sys
from pathlib import Path

# Check for unsloth
try:
    from unsloth import FastLanguageModel
    from unsloth import is_bfloat16_supported
except ImportError:
    print("ERROR: unsloth not installed. Run: pip install unsloth")
    sys.exit(1)

try:
    from trl import SFTTrainer
    from transformers import TrainingArguments
except ImportError:
    print("ERROR: trl not installed. Run: pip install trl")
    sys.exit(1)

try:
    from datasets import load_dataset
except ImportError:
    print("ERROR: datasets not installed. Run: pip install datasets")
    sys.exit(1)


# Default config
DEFAULT_MODEL = "unsloth/Qwen2.5-14B-Instruct-bnb-4bit"
DEFAULT_MAX_SEQ_LENGTH = 2048
DEFAULT_R = 16  # LoRA rank
DEFAULT_LORA_ALPHA = 16
DEFAULT_MAX_STEPS = 120


def get_prompt_template() -> str:
    """System prompt for semantic tokenization from NL queries (top-k)."""
    return """You are a semantic tokenizer for venue retrieval.

Given a user query, output top-k comma-separated token sequences (each 64 integers, 0-255 range) separated by | to retrieve matching venues.

### Query:
{input}

### Response (top-k token sequences separated by |):
{output}"""


def formatting_prompts_func(examples, tokenizer):
    """Format examples for training."""
    inputs = examples["input"]
    outputs = examples["output"]
    texts = []

    for input_text, output_text in zip(inputs, outputs):
        text = get_prompt_template().format(input=input_text, output=output_text)
        texts.append(text + tokenizer.eos_token)

    return {"text": texts}


def load_training_data(train_path: str, val_path: str, tokenizer):
    """Load and format training data."""
    # Load datasets
    train_dataset = load_dataset("json", data_files=train_path, split="train")
    val_dataset = load_dataset("json", data_files=val_path, split="train")

    # Extract input/output from messages structure
    def extract_io(example):
        messages = example["messages"]
        user_msg = next((m["content"] for m in messages if m["role"] == "user"), "")
        assistant_msg = next(
            (m["content"] for m in messages if m["role"] == "assistant"), ""
        )
        return {"input": user_msg, "output": assistant_msg}

    train_dataset = train_dataset.map(
        extract_io, remove_columns=train_dataset.column_names
    )
    val_dataset = val_dataset.map(extract_io, remove_columns=val_dataset.column_names)

    # Format with prompt template
    train_dataset = train_dataset.map(
        lambda x: formatting_prompts_func(x, tokenizer),
        batched=True,
    )
    val_dataset = val_dataset.map(
        lambda x: formatting_prompts_func(x, tokenizer),
        batched=True,
    )

    return train_dataset, val_dataset


def train_student_model(
    train_data_path: str,
    val_data_path: str,
    output_dir: str,
    model_name: str = DEFAULT_MODEL,
    max_seq_length: int = DEFAULT_MAX_SEQ_LENGTH,
    max_steps: int = DEFAULT_MAX_STEPS,
    per_device_train_batch_size: int = 2,
    gradient_accumulation_steps: int = 4,
    learning_rate: float = 2e-4,
    warmup_steps: int = 5,
) -> None:
    """Fine-tune student model with Unsloth."""
    output_dir = Path(output_dir)

    print(f"[Unsloth] Loading model: {model_name}")
    print(f"[Unsloth] Max sequence length: {max_seq_length}")

    # Load model in 4-bit
    model, tokenizer = FastLanguageModel.from_pretrained(
        model_name=model_name,
        max_seq_length=max_seq_length,
        dtype=None,  # Auto-detect
        load_in_4bit=True,
    )

    print(f"[Unsloth] Model loaded: {model_name}")
    print(f"[Unsloth] Tokenizer EOS: {tokenizer.eos_token}")

    # Add LoRA adapters
    print(f"[Unsloth] Adding LoRA adapters (r={DEFAULT_R})")
    model = FastLanguageModel.get_peft_model(
        model,
        r=DEFAULT_R,
        target_modules=[
            "q_proj",
            "k_proj",
            "v_proj",
            "o_proj",
            "gate_proj",
            "up_proj",
            "down_proj",
        ],
        lora_alpha=DEFAULT_LORA_ALPHA,
        lora_dropout=0,
        bias="none",
        use_gradient_checkpointing="unsloth",
        random_state=3407,
        use_rslora=False,
    )

    # Load training data
    print(f"[Unsloth] Loading training data from {train_data_path}")
    train_dataset, val_dataset = load_training_data(
        train_data_path, val_data_path, tokenizer
    )
    print(
        f"[Unsloth] Train samples: {len(train_dataset)}, Val samples: {len(val_dataset)}"
    )

    # Create trainer
    print(
        f"[Unsloth] Creating trainer (batch={per_device_train_batch_size}, grad_accum={gradient_accumulation_steps})"
    )

    trainer = SFTTrainer(
        model=model,
        tokenizer=tokenizer,
        train_dataset=train_dataset,
        eval_dataset=val_dataset,
        dataset_text_field="text",
        max_seq_length=max_seq_length,
        dataset_num_proc=2,
        packing=False,
        args=TrainingArguments(
            per_device_train_batch_size=per_device_train_batch_size,
            per_device_eval_batch_size=per_device_train_batch_size,
            gradient_accumulation_steps=gradient_accumulation_steps,
            warmup_steps=warmup_steps,
            max_steps=max_steps,
            learning_rate=learning_rate,
            fp16=not is_bfloat16_supported(),
            bf16=is_bfloat16_supported(),
            logging_steps=1,
            eval_strategy="steps",
            eval_steps=max_steps // 4,
            save_strategy="steps",
            save_steps=max_steps // 3,
            optim="adamw_8bit",
            weight_decay=0.01,
            lr_scheduler_type="linear",
            seed=3407,
            output_dir=str(output_dir),
            report_to=["none"],  # No wandb/tensorboard
        ),
    )

    # Train
    print(f"[Unsloth] Starting training for {max_steps} steps...")
    trainer.train()

    # Save LoRA adapters
    print(f"[Unsloth] Saving LoRA adapters to {output_dir}")
    model.save_pretrained(str(output_dir))
    tokenizer.save_pretrained(str(output_dir))

    # Export to GGUF for Ollama
    gguf_path = output_dir / "gguf"
    print("[Unsloth] Exporting to GGUF format...")
    try:
        model.save_pretrained_gguf(
            str(gguf_path),
            tokenizer,
            quantization_method="q4_k_m",
        )
        print(f"[Unsloth] GGUF saved to {gguf_path}")
    except Exception as e:
        print(f"[Unsloth] Warning: GGUF export failed: {e}")
        print(f"[Unsloth] LoRA adapters saved to {output_dir}")

    print("[Unsloth] Done!")
    print(f"  LoRA weights: {output_dir}")
    if gguf_path.exists():
        print(f"  GGUF model: {gguf_path}")


def main() -> int:
    import argparse

    p = argparse.ArgumentParser(description="Fine-tune student model with Unsloth")
    p.add_argument(
        "--training-data",
        required=True,
        help="Path to training JSONL",
    )
    p.add_argument(
        "--validation-data",
        required=True,
        help="Path to validation JSONL",
    )
    p.add_argument(
        "--output-dir",
        default="/tmp/rpg_student",
        help="Output directory for model",
    )
    p.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help="Base model to fine-tune",
    )
    p.add_argument(
        "--max-seq-length",
        type=int,
        default=DEFAULT_MAX_SEQ_LENGTH,
        help="Max sequence length",
    )
    p.add_argument(
        "--max-steps",
        type=int,
        default=DEFAULT_MAX_STEPS,
        help="Training steps",
    )
    p.add_argument(
        "--per-device-train-batch-size",
        type=int,
        default=2,
        help="Batch size per device",
    )
    p.add_argument(
        "--gradient-accumulation-steps",
        type=int,
        default=4,
        help="Gradient accumulation steps",
    )
    p.add_argument(
        "--learning-rate",
        type=float,
        default=2e-4,
        help="Learning rate",
    )
    args = p.parse_args()

    train_student_model(
        train_data_path=args.training_data,
        val_data_path=args.validation_data,
        output_dir=args.output_dir,
        model_name=args.model,
        max_seq_length=args.max_seq_length,
        max_steps=args.max_steps,
        per_device_train_batch_size=args.per_device_train_batch_size,
        gradient_accumulation_steps=args.gradient_accumulation_steps,
        learning_rate=args.learning_rate,
    )

    return 0


if __name__ == "__main__":
    sys.exit(main())
