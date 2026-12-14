SELECT
  *
FROM
  books
  LEFT JOIN authors ON AuthorId = authors.Id
