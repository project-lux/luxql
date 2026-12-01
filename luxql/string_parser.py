"""
Boolean query parser for the simple string query syntax.

This module provides a parser for boolean queries with the following features:
- Boolean operators: AND, OR, NOT (case-sensitive, capitalized, whole words)
- Parentheses for grouping: ( )
- Term lists: consecutive terms treated as separate items in a list
- Quoted strings for multi-word terms: "hello world"
- Single word terms: hello, world
- Field-qualified terms: title:fish, author:"John Doe"
- Proper operator precedence: NOT > AND > OR
- Relationships using -> operator
- Numeric comparitors for field values: > >= < <= == != and =

The grammar, loosest binding first:

    query      : expression END
    expression : expression OR expression      (left associative)
               | expression AND expression     (left associative)
               | NOT expression
               | ( expression )
               | term_list
    term_list  : term+
    term       : WORD | QUOTED_STRING
               | field_chain COLON (WORD | QUOTED_STRING)
               | field_chain COMPARATOR (WORD | QUOTED_STRING)
    field_chain: WORD (ARROW WORD)*

It is a hand-written recursive-descent parser. It used to be built with PLY, whose
lexer took AND, OR and NOT off the front of any word (ORANGE was OR + ANGE) and
whose error recovery silently dropped tokens.

Examples:
    Basic usage:
        parser = QueryParser()
        ast = parser.parse('title:fish AND author:gibson')

"""

# This doesn't work:
# creator->(name:Rob AND name:Sanderson)

import re

from .query import LuxAPI, LuxBoolean, LuxLeaf, LuxRelationship

KEYWORDS = ("AND", "OR", "NOT")

# One alternative per token type, tried in order. Whitespace and any character
# that is not part of a token are skipped, so o'brien reads as two words.
_TOKEN_RE = re.compile(
    r"""
    (?P<SKIP>\s+)
    | (?P<QUOTED_STRING>"[^"]*")
    | (?P<ARROW>->)
    | (?P<COMPARATOR>>=|<=|==|!=|>|<|=)
    | (?P<COLON>:)
    | (?P<LPAREN>\()
    | (?P<RPAREN>\))
    | (?P<WORD>[\w.]+)
    | (?P<UNKNOWN>.)
    """,
    re.VERBOSE | re.DOTALL,
)


class QuerySyntaxError(ValueError):
    """A string query that does not fit the grammar."""


class Token:
    __slots__ = ("type", "value", "pos")

    def __init__(self, type, value, pos):
        self.type = type
        self.value = value
        self.pos = pos

    def __repr__(self):
        return f"Token({self.type}, {self.value!r}, {self.pos})"


def tokenize(query_string):
    """The tokens of ``query_string``, as a list of Token."""
    tokens = []
    for m in _TOKEN_RE.finditer(query_string):
        kind = m.lastgroup
        if kind in ("SKIP", "UNKNOWN"):
            continue
        value = m.group()
        if kind == "QUOTED_STRING":
            value = value[1:-1]
        elif kind == "WORD" and value in KEYWORDS:
            kind = value
        tokens.append(Token(kind, value, m.start()))
    return tokens


# AST Node classes
class ASTNode:
    pass


class BinaryOp(ASTNode):
    def __init__(self, left, op, right):
        self.left = left
        self.op = op
        self.right = right

    def __repr__(self):
        return f"BinaryOp({self.left}, {self.op}, {self.right})"

    def to_json(self):
        return {self.op: [self.left.to_json(), self.right.to_json()]}

    def to_luxql(self, parent):
        bl = LuxBoolean(self.op, parent)
        self.left.to_luxql(bl)
        self.right.to_luxql(bl)
        return bl


class UnaryOp(ASTNode):
    def __init__(self, op, operand):
        self.op = op
        self.operand = operand

    def __repr__(self):
        return f"UnaryOp({self.op}, {self.operand})"

    def to_json(self):
        return {self.op: [self.operand.to_json()]}

    def to_luxql(self, parent):
        bl = LuxBoolean(self.op, parent)
        self.operand.to_luxql(bl)
        return bl


class Term(ASTNode):
    def __init__(self, value, fields=None, comparitor=None):
        self.value = value
        self.fields = fields if fields is not None else []
        self.comparitor = comparitor

    def __repr__(self):
        if self.fields:
            f = "->".join(self.fields)
            if self.comparitor:
                return f"Term({f}{self.comparitor}{self.value})"
            return f"Term({f}:{self.value})"
        return f"Term({self.value})"

    def __str__(self):
        if self.fields:
            f = "->".join(self.fields)
            if self.comparitor:
                f = f + self.comparitor
            else:
                f = f + ":"
        else:
            f = ""
        if " " in self.value:
            return f'{f}"{self.value}"'
        else:
            return f"{f}{self.value}"

    def to_json(self):
        if self.fields:
            result = {}
            top = result
            for f in self.fields[:-1]:
                result[f] = {}
                result = result[f]
            result[self.fields[-1]] = str(self.value)
            if self.comparitor:
                result["_comp"] = self.comparitor
            return top
        else:
            fld = {"text": str(self.value)}
            if self.comparitor:
                fld["_comp"] = self.comparitor
            return fld

    def to_luxql(self, parent):
        if self.fields:
            # Make a chain of LuxRelationships
            top = None
            current_parent = parent
            for f in self.fields[:-1]:
                rel = LuxRelationship(f, current_parent)
                if top is None:
                    top = rel
                current_parent = rel
            leaf = LuxLeaf(
                self.fields[-1],
                current_parent,
                str(self.value),
                comparitor=self.comparitor,
            )
            if top:
                return top
            else:
                return leaf
        else:
            # single LuxLeaf
            leaf = LuxLeaf("text", parent, str(self.value), comparitor=self.comparitor)
            return leaf


class TermList(ASTNode):
    def __init__(self, terms):
        self.terms = terms

    def __repr__(self):
        return f"TermList({self.terms})"

    def __iter__(self):
        return iter(self.terms)

    def __getitem__(self, index):
        return self.terms[index]

    def __len__(self):
        return len(self.terms)

    def to_json(self):
        return {"AND": [term.to_json() for term in self.terms]}

    def to_luxql(self, parent):
        if isinstance(parent, LuxBoolean):
            bl = parent
        else:
            bl = LuxBoolean("AND", parent=parent)
        for term in self.terms:
            term.to_luxql(bl)
        return bl


class _Parser:
    """Recursive descent over one query's tokens; one method per grammar rule."""

    def __init__(self, query_string):
        self.tokens = tokenize(query_string)
        self.pos = 0

    def peek(self):
        return self.tokens[self.pos].type if self.pos < len(self.tokens) else None

    def take(self, *types):
        if self.peek() not in types:
            self.error(f"expected {' or '.join(types)}")
        tok = self.tokens[self.pos]
        self.pos += 1
        return tok

    def error(self, message):
        if self.pos < len(self.tokens):
            tok = self.tokens[self.pos]
            where = f"{tok.type} ({tok.value!r}) at position {tok.pos}"
        else:
            where = "end of query"
        raise QuerySyntaxError(f"Syntax error at {where}: {message}")

    def query(self):
        result = self.or_expression()
        if self.peek() is not None:
            self.error("expected AND, OR or end of query")
        return result

    def or_expression(self):
        left = self.and_expression()
        while self.peek() == "OR":
            op = self.take("OR").value
            left = BinaryOp(left, op, self.and_expression())
        return left

    def and_expression(self):
        left = self.not_expression()
        while self.peek() == "AND":
            op = self.take("AND").value
            left = BinaryOp(left, op, self.not_expression())
        return left

    def not_expression(self):
        if self.peek() == "NOT":
            op = self.take("NOT").value
            return UnaryOp(op, self.not_expression())
        return self.primary()

    def primary(self):
        if self.peek() == "LPAREN":
            self.take("LPAREN")
            result = self.or_expression()
            self.take("RPAREN")
            return result
        if self.peek() not in ("WORD", "QUOTED_STRING"):
            self.error("expected a term, NOT or (")
        terms = []
        while self.peek() in ("WORD", "QUOTED_STRING"):
            terms.append(self.term())
        return TermList(terms)

    def term(self):
        if self.peek() == "QUOTED_STRING":
            return Term(self.take("QUOTED_STRING").value)
        fields = [self.take("WORD").value]
        if self.peek() not in ("ARROW", "COLON", "COMPARATOR"):
            return Term(fields[0])
        while self.peek() == "ARROW":
            self.take("ARROW")
            fields.append(self.take("WORD").value)
        comparitor = None
        if self.peek() == "COMPARATOR":
            comparitor = self.take("COMPARATOR").value
        else:
            self.take("COLON")
        value = self.take("WORD", "QUOTED_STRING").value
        return Term(value, fields=fields, comparitor=comparitor)


class QueryParser:
    """
    A parser for boolean queries.

    This parser handles boolean expressions with AND, OR, NOT operators,
    parentheses for grouping, field-qualified terms, and term lists.

    Features:
        - Case-sensitive boolean operators (AND, OR, NOT)
        - Parentheses for expression grouping
        - Term lists: consecutive terms as separate list items
        - Quoted strings for exact multi-word terms
        - Single word terms
        - Field-qualified terms: field:value, field:"quoted value"
        - Proper operator precedence (NOT > AND > OR)

    Example:
        parser = QueryParser()
        ast = parser.parse('title:python author:gibson "machine learning" OR tags:scala')
    """

    def parse_strict(self, query_string):
        """The AST of ``query_string``; raises QuerySyntaxError if it does not parse."""
        return _Parser(query_string).query()

    def make_query(self, query_string, scope=None):
        api = LuxAPI(scope)
        result = self.parse_strict(query_string)
        return result.to_luxql(api)

    def parse(self, query_string):
        """
        Parse a boolean query string and return an Abstract Syntax Tree (AST).

        Args:
            query_string (str): The boolean query to parse

        Returns:
            ASTNode or None: The root node of the AST, or None if parsing fails.
            Use parse_strict to get the reason instead.

        Example:
            ast = parser.parse('title:a author:b AND (content:c OR tags:d)')
            # Returns: BinaryOp with field-qualified terms
        """
        try:
            return self.parse_strict(query_string)
        except QuerySyntaxError:
            return None

    def tokenize(self, query_string):
        """
        Tokenize a query string for debugging purposes.

        Args:
            query_string (str): The query string to tokenize

        Returns:
            list: List of (token_type, token_value) tuples

        Example:
            tokens = parser.tokenize('title:a author:"John Doe" AND content:b')
            # Returns: [('WORD', 'title'), ('COLON', ':'), ('WORD', 'a'), ...]
        """
        return [(tok.type, tok.value) for tok in tokenize(query_string)]


def print_ast(node, indent=0):
    """
    Pretty print the AST structure for debugging and visualization.

    Args:
        node (ASTNode): The AST node to print
        indent (int, optional): Current indentation level. Defaults to 0.

    Example:
        ast = parser.parse('title:a AND (author:b OR content:c)')
        print_ast(ast)
        # Output shows field-qualified terms in the structure
    """
    spaces = "  " * indent

    if isinstance(node, Term):
        if node.fields:
            field_chain = "->".join(node.fields)
            print(f"{spaces}Term: '{field_chain} : {node.value}'")
        else:
            print(f"{spaces}Term: '{node.value}'")

    elif isinstance(node, TermList):
        if len(node.terms) == 1:
            term = node.terms[0]
            if term.fields:
                field_chain = "->".join(term.fields)
                print(f"{spaces}Term: '{field_chain} : {term.value}'")
            else:
                print(f"{spaces}Term: '{term.value}'")
        else:
            term_strs = []
            for term in node.terms:
                if term.fields:
                    field_chain = "->".join(term.fields)
                    term_strs.append(f"{field_chain} : {term.value}")
                else:
                    term_strs.append(term.value)
            print(f"{spaces}TermList: {term_strs}")
            for term in node.terms:
                if term.fields:
                    field_chain = "->".join(term.fields)
                    print(f"{spaces}  Term: '{field_chain} : {term.value}'")
                else:
                    print(f"{spaces}  Term: '{term.value}'")

    elif isinstance(node, UnaryOp):
        print(f"{spaces}UnaryOp: {node.op}")
        print_ast(node.operand, indent + 1)

    elif isinstance(node, BinaryOp):
        print(f"{spaces}BinaryOp: {node.op}")
        print_ast(node.left, indent + 1)
        print_ast(node.right, indent + 1)


# Quick usage examples and basic testing
if __name__ == "__main__":
    parser = QueryParser()

    # Test queries with fields
    test_queries = [
        "title:fish author:gibson",
        'title:"science fiction" AND author:gibson',
        'title:python java OR author:"John Doe"',
        'content:a title:b "unfielded term" OR tags:c',
        "NOT title:fish AND (author:gibson OR tags:cyberpunk)",
        "title:a title:b AND content:c",  # Multiple terms for same field
        '(title:fish OR author:gibson) AND content:"neural network"',
        "classification->name:painting AND shows->depicts->encountered->classification:fossil",
        "author->name:Rob OR about->broader->broader:paintings",
        'creator->person->name:"John Doe" AND subject->classification->broader:art',
        'NOT creator->name:Smith AND (about->type:book OR format->medium:"digital")',
        'a->b:simple AND complex->chain->with->many->levels:"complex value"date > 1200',
    ]

    for query in test_queries:
        print(f"\nParsing query: {query}")
        try:
            print_ast(parser.parse_strict(query))
        except QuerySyntaxError as e:
            print(e)
        print("-" * 50)
