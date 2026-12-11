SELECT
  *
FROM
  books
  FULL OUTER JOIN authors ON AuthorId = authors.Id
