from abc import ABC, abstractmethod 
import typing

class DataProcessor(ABC):
    @abstractmethod
    def validate(self, data: Any) -> bool:
    def ingest(self, data: Any) -> None: 
    def output(self) -> tuple[int, str]:

class NumericProcessor(DataProcessor):

class TextProcessor(DataProcessor):

class LogProcessor(DataProcessor):

if __name__ == "__main__":
   dataprocessor =  DataProcessor()