"""PyTorch Strategy Selection Neural Network for NEXUS Level 1."""

import torch
import torch.nn as nn


class StrategySelectionNet(nn.Module):
    def __init__(self, input_dim: int = 8, num_classes: int = 5):
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(input_dim, 64),
            nn.ReLU(),
            nn.Dropout(0.1),
            nn.Linear(64, 32),
            nn.ReLU(),
            nn.Linear(32, num_classes),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.net(x)
